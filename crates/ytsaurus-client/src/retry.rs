//! Retries of a request that gave an error with a temporary cause.
//!
//! The rules are in the
//! [HTTP command reference](https://ytsaurus.tech/docs/en/api/commands#retry):
//!
//! - The client can send a light command that does not mutate again with no
//!   change.
//! - A mutating light command must have a `mutation_id` (a GUID) in the
//!   initial request and in each retry. The first request has `retry=%false`,
//!   and each retry has `retry=%true`. The cluster keeps the first response
//!   for five to ten minutes. It returns that response and does not apply the
//!   change a second time.
//! - A retry of a heavy command is not possible. The documented procedure to
//!   make a heavy command atomic is a transaction.
//!
//! The errors that get a retry are those of the HTTP retry list of the Python
//! client (`get_retriable_errors` in `yt/python/yt/wrapper/http_helpers.py`):
//!
//! - Transport errors.
//! - Request timeouts.
//! - A proxy that is not available or is overloaded.
//! - A banned proxy.
//!
//! The exception is a transport error in which the TLS layer rejects the
//! certificate for a cause that the configuration of this client decided
//! ([`SETTLED_REJECTIONS`]). The client reports that error at the first
//! attempt.

use std::time::Duration;

use crate::error::{ClientError, Result};

/// How the client can send a command again, and where a heavy command goes.
///
/// The classes are from the two bits that each command declares in the
/// registry of the cluster: if it mutates and if it is heavy. The commands
/// that this crate models have their class.
/// [`Client::raw_command_with`](crate::Client::raw_command_with) has a class
/// parameter for a command that this crate does not model.
///
/// **[`Repeatable::Never`] is the safe answer and the default there.** A retry
/// of a mutating command applies the command two times unless the mutation
/// cache of the master includes it. The cache does not include the scheduler.
/// For this cause [`Client::abort_operation`](crate::Client::abort_operation)
/// is `Never`, although it is light and mutating.
///
/// The enum is `#[non_exhaustive]`, and thus a release can add more of the
/// shapes of the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Repeatable {
    /// Safe to send again with no change, and with no mutation ID to remove
    /// duplicates.
    ///
    /// A light command that does not mutate is in this class. A mutating
    /// command is in this class when the cluster gives the same answer each
    /// time that the command arrives:
    /// [`Client::suspend_operation`](crate::Client::suspend_operation) and
    /// [`Client::update_operation_parameters`](crate::Client::update_operation_parameters).
    ///
    /// **An idempotent command can have a retry with an effect.** The
    /// scheduler can release the operation before a retry arrives. The answer
    /// to that retry is `No such operation`, and thus the client can report an
    /// applied change as an error.
    Freely,
    /// Mutating and light: each request has a `mutation_id`.
    ///
    /// The cluster keeps the first response for five to ten minutes. It
    /// returns that response and does not apply the change a second time
    /// (refer to [`MutationId`]).
    WithMutationId,
    /// Mutating, and not in the mutation cache of the master. The client
    /// sends it one time with each policy: no component removes the duplicate
    /// of a second request.
    Never,
    /// Heavy: table data, file data and row data of dynamic tables, in the
    /// two directions.
    ///
    /// The client sends it one time, as with [`Repeatable::Never`]. The
    /// documented procedure to make a heavy command atomic is a transaction.
    ///
    /// This class also sets where the command goes. An installation with
    /// proxy roles refuses heavy requests on a control proxy. Thus the client
    /// asks `/hosts` for a pool of proxies when a heavy command must have one.
    /// It asks again when the age of the answer is more than the refresh
    /// interval. The discovered hosts must be in the domain of the configured
    /// address (refer
    /// to [`Client::with_heavy_proxies_anywhere`](crate::Client::with_heavy_proxies_anywhere)
    /// and [where a heavy command goes](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#where-a-heavy-command-goes)).
    ///
    /// The modeled heavy commands are `write_table`, `read_table`,
    /// `write_file`, `read_file`, `get_job_input`, `get_job_stderr`,
    /// `lookup_rows`, `select_rows`, `insert_rows` and `delete_rows`. Each is
    /// `isHeavy` in the
    /// [driver registry](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/driver/driver.cpp)
    /// of the cluster. A raw command with a data stream in one of the two
    /// directions also goes in this class, for each value from the caller.
    Heavy,
}

/// YTsaurus error codes for which a second attempt can help.
///
/// A code that shows an incorrect request, for example 500 (resolve error) or
/// 501 (node exists), is not in this list: a retry only delays the report.
const RETRIABLE_CODES: &[i64] = &[
    3,    // request timed out
    100,  // transport error
    105,  // RPC unavailable: the scheduler cannot connect to the master
    108,  // request queue size limit exceeded
    904,  // request rate limit exceeded
    2100, // proxy banned
];

/// HTTP statuses for which a second attempt can help, when the cluster sent
/// no error document to examine.
const RETRIABLE_STATUSES: &[u16] = &[429, 500, 502, 503, 504];

/// The text with which `rustls` 0.23 starts a decision about the certificate
/// of the peer.
///
/// From its `Display for Error`: `InvalidCertificate(reason)` is rendered as
/// this prefix and then `reason`, which [`SETTLED_REJECTIONS`] reads.
const CERTIFICATE_VERDICT: &str = "invalid peer certificate: ";

/// The certificate decisions that a second attempt cannot change.
///
/// The two decisions change only with the configuration of this client:
///
/// - `UnknownIssuer`: the chain does not end in a trusted root. Only
///   `YT_CA_BUNDLE` or the `platform-verifier` feature changes the roots.
/// - `NotValidForName`, and `certificate not valid for name `, which is the
///   same decision in the text that `Display for CertificateError` renders.
///   The webpki verifier makes only `NotValidForNameContext`. Thus the variant
///   name alone matches nothing in the default build.
///
/// A retry is possible for all other decisions, because the next answer can
/// be different:
///
/// - `Other(..)`: `rustls-platform-verifier` reports in this form a
///   revocation lookup with an error, or a trust store that it cannot read.
/// - `Expired` and `NotValidYet`: they apply to one proxy of a fleet, and a
///   rotation is possibly in progress.
/// - `invalid certificate revocation list` and `peer sent no certificates`:
///   they are temporary.
///
/// More data is in the
/// [protocol reference](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#tls).
const SETTLED_REJECTIONS: &[&str] = &[
    "UnknownIssuer",
    "NotValidForName",
    "certificate not valid for name ",
];

/// The number of attempts for a request, and the delays between them.
///
/// The default is five attempts. The delay starts at one second, doubles
/// after each attempt, and has a maximum of ten seconds. The total is
/// approximately fifteen seconds. That is sufficient for a proxy to start
/// again or for a scheduler to connect again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    /// Tells if the policy reports a retry (refer to [`RetryPolicy::quiet`]).
    report: bool,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: 5,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(10),
            report: true,
        }
    }
}

impl RetryPolicy {
    /// A policy of `attempts` attempts in total. The wait is `initial_backoff`
    /// after the first error, and doubles to a maximum of `max_backoff`.
    ///
    /// An `attempts` of zero becomes one.
    #[must_use]
    pub fn new(attempts: u32, initial_backoff: Duration, max_backoff: Duration) -> Self {
        Self {
            attempts: attempts.max(1),
            initial_backoff,
            max_backoff,
            report: true,
        }
    }

    /// A policy that sends one time and reports the result.
    #[must_use]
    pub fn none() -> Self {
        Self::new(1, Duration::ZERO, Duration::ZERO)
    }

    /// The same policy, with retries that the client does not report.
    ///
    /// The client usually reports a retry on stderr, or as a `WARN` event
    /// with the `tracing` feature. This policy stops the two. In a job,
    /// stderr is the diagnostic buffer of the cluster, which has a limit.
    /// Thus a [`Client`](crate::Client) made there is quiet from the start.
    /// [`RetryPolicy::loud`] reverses this.
    ///
    /// ```
    /// use ytsaurus_client::{Client, RetryPolicy};
    ///
    /// let client = Client::new("http://localhost:8000")
    ///     .with_retries(RetryPolicy::default().quiet());
    /// ```
    #[must_use]
    pub fn quiet(mut self) -> Self {
        self.report = false;
        self
    }

    /// The same policy, with a report of each retry.
    ///
    /// This is the default for a client that is not in a job. In a job, it
    /// puts the messages back.
    #[must_use]
    pub fn loud(mut self) -> Self {
        self.report = true;
        self
    }

    /// Tells if this policy reports its retries.
    ///
    /// `false` also stops [`crate::observe::declined`], for the same cause.
    pub(crate) fn reports(self) -> bool {
        self.report
    }

    /// The wait after error number `attempt`, where the first error is one.
    fn backoff(self, attempt: u32) -> Duration {
        let doubled = self
            .initial_backoff
            .checked_mul(1_u32.checked_shl(attempt - 1).unwrap_or(u32::MAX))
            .unwrap_or(self.max_backoff);
        doubled.min(self.max_backoff)
    }
}

/// A GUID by which the cluster removes the duplicates of a mutation.
///
/// The client makes one for each mutating command that it can send again. A
/// caller that saves its own ID can continue after a crash. A replay of the
/// command returns the initial result and does not start a second operation
/// (refer to [`Client::start_operation_with`](crate::Client::start_operation_with)).
///
/// **A replay must say that it is a replay.** Without the retry flag, the
/// cluster refuses a known ID with
/// `Duplicate request is not marked as "retry"`.
///
/// ```
/// use ytsaurus_client::MutationId;
///
/// let first = MutationId::new();       // the original request
/// let again = first.as_retry();        // the same mutation, sent again
///
/// assert_eq!(first.as_str(), again.as_str());
/// assert!(!first.is_retry() && again.is_retry());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationId {
    id: String,
    retry: bool,
}

impl MutationId {
    /// A new ID, for an initial request.
    #[must_use]
    pub fn new() -> Self {
        Self {
            id: generate(),
            retry: false,
        }
    }

    /// The same ID, marked as a replay of a request that the client sent
    /// before.
    ///
    /// The cluster then returns the first response and does not refuse the
    /// request.
    #[must_use]
    pub fn as_retry(&self) -> Self {
        Self {
            id: self.id.clone(),
            retry: true,
        }
    }

    /// The ID, in the form in which YTsaurus writes a GUID.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.id
    }

    /// Tells if this request is a replay.
    #[must_use]
    pub fn is_retry(&self) -> bool {
        self.retry
    }
}

impl Default for MutationId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for MutationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.id)
    }
}

/// Makes a GUID in the form that the cluster prints: four 32-bit numbers in
/// hex, with no leading zeros, for example `b4ef546-e730447d-103e8-20cfe65`.
/// The bits come from [`crate::unique::word`].
fn generate() -> String {
    let mut parts = [0_u32; 4];
    for (i, pair) in parts.chunks_mut(2).enumerate() {
        let value = crate::unique::word(i as u64);
        pair[0] = (value >> 32) as u32;
        pair[1] = value as u32;
    }

    format!(
        "{:x}-{:x}-{:x}-{:x}",
        parts[0], parts[1], parts[2], parts[3]
    )
}

/// Tells if the same request can possibly get an answer with no error after
/// a wait.
///
/// This is the question of the retry loop. [`worth_asking_again`] tells if a
/// request to a different place can help.
pub(crate) fn is_retriable(error: &ClientError) -> bool {
    match error {
        // No answer, which tells nothing against the command, unless the TLS
        // layer refused the certificate.
        ClientError::Transport { source, .. } => !rejected_the_certificate(source),
        ClientError::Http { status, .. } => RETRIABLE_STATUSES.contains(status),
        ClientError::Cluster { code, raw, .. } => {
            RETRIABLE_CODES.contains(code) || raw_contains_code(raw, RETRIABLE_CODES)
        }
        _ => false,
    }
}

/// Tells if the TLS layer refused the certificate of the cluster.
///
/// Only for a decision in [`SETTLED_REJECTIONS`] (refer to
/// [`settled_certificate_verdict`]).
fn rejected_the_certificate(error: &ureq::Error) -> bool {
    settled_certificate_verdict(error).is_some()
}

/// Returns the decision of [`SETTLED_REJECTIONS`] that the TLS layer
/// returned, if there is one.
///
/// `rustls` wraps its error in an `io::Error` with `ErrorKind::InvalidData`
/// (`ConnectionCommon::complete_io`), and `ureq` passes it through as
/// `ureq::Error::Io`. `ureq` and `ureq-proto` do not make an error with that
/// `ErrorKind` themselves. This crate has no dependency on `rustls`, and thus
/// the function compares the rendered text. Three conditions make the
/// comparison narrow:
///
/// - The `ErrorKind` (the TLS layer).
/// - The [`CERTIFICATE_VERDICT`] prefix (the certificate, not the handshake).
/// - [`SETTLED_REJECTIONS`].
///
/// The function returns the decision itself because
/// `error::certificate_advice` has different advice for `UnknownIssuer` and
/// `NotValidForName`. That caller uses this function and does not write its
/// own comparison.
pub(crate) fn settled_certificate_verdict(error: &ureq::Error) -> Option<&'static str> {
    let ureq::Error::Io(io) = error else {
        return None;
    };

    if io.kind() != std::io::ErrorKind::InvalidData {
        return None;
    }

    let message = io.to_string();
    let (_, reason) = message.split_once(CERTIFICATE_VERDICT)?;

    // `starts_with`: an `Other(..)` message that quotes `UnknownIssuer` is
    // not that decision.
    SETTLED_REJECTIONS
        .iter()
        .find(|settled| reason.starts_with(*settled))
        .copied()
}

/// Looks for one of `wanted` in all levels of an error document.
///
/// The outer code is frequently a wrapper (`Request retries failed`, `Error
/// resolving path`), and the code that decides is in `inner_errors`. For a
/// document that is not JSON the answer is `false`, because the caller
/// examined the outer code before this call.
pub(crate) fn raw_contains_code(raw: &str, wanted: &[i64]) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    contains_code(&value, wanted)
}

/// The search: the code of this error, then each error that is nested in it.
fn contains_code(value: &serde_json::Value, wanted: &[i64]) -> bool {
    if let Some(code) = value.get("code").and_then(serde_json::Value::as_i64)
        && wanted.contains(&code)
    {
        return true;
    }

    value
        .get("inner_errors")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|inner| inner.iter().any(|error| contains_code(error, wanted)))
}

/// Each code in an error document, from the outer level first, depth first.
/// This is the sequence in which [`raw_contains_code`] searches.
///
/// The list omits a code that is too large for `i32`, the width that the two
/// transports use. A document that is not JSON gives no codes, and the caller
/// uses the outer code that it has.
pub(crate) fn raw_codes(raw: &str) -> Vec<i32> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Vec::new();
    };
    let mut codes = Vec::new();
    collect_codes(&value, &mut codes);
    codes
}

fn collect_codes(value: &serde_json::Value, codes: &mut Vec<i32>) {
    if let Some(code) = value
        .get("code")
        .and_then(serde_json::Value::as_i64)
        .and_then(|code| i32::try_from(code).ok())
    {
        codes.push(code);
    }
    for inner in value
        .get("inner_errors")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
    {
        collect_codes(inner, codes);
    }
}

/// Tells if the same question to the cluster can possibly get a different
/// answer.
///
/// [`is_retriable`] tells if a wait can help. This function tells if a second
/// question can help at some time. Its caller is `Transport::base_for`, for a
/// `/hosts` lookup or refresh that gave an error. The caller then asks again
/// soon, or after one interval.
///
/// The result is `is_retriable` plus two cases in which the receiver of the
/// request, not the time, was incorrect. One case is a proxy that refuses
/// heavy work because of its role. The other case is a
/// [`ClientError::Redirected`]: the routing of a balancer can be different
/// the next time, and only the redirect itself is not permitted. For a
/// rejected certificate the result stays `false`, because a second question
/// does not make a host trusted.
pub(crate) fn worth_asking_again(error: &ClientError) -> bool {
    is_retriable(error)
        || refused_for_being_the_wrong_proxy(error)
        || matches!(error, ClientError::Redirected { .. })
}

/// Tells if the cause of the error of a heavy command is possibly the host
/// that got the command, and not the request.
///
/// `Transport::after_heavy` asks this to decide if it removes a discovered
/// proxy from the pool. The result is [`worth_asking_again`] plus each
/// certificate rejection of [`SETTLED_REJECTIONS`]. `NotValidForName` applies
/// to the name of one host, and other proxies can have good certificates.
///
/// The removal on `UnknownIssuer` is also safe. When all hosts of the fleet
/// have it, each command removes one host until the pool is empty. Then the
/// fallback and a new `/hosts` request do the work. An error that the request
/// caused (a resolve error, a schema mismatch) keeps the host.
pub(crate) fn attributable_to_the_host(error: &ClientError) -> bool {
    matches!(error, ClientError::Transport { source, .. } if rejected_the_certificate(source))
        || worth_asking_again(error)
}

/// Tells if the proxy refused the request because of its role.
///
/// `Control proxy may not serve heavy requests with input data` is a cluster
/// error with code 1. A second request to the same proxy cannot help, which
/// is the answer of [`is_retriable`]. A new `/hosts` request corrects it (an
/// operator can change `default_role_filter` to include control proxies).
fn refused_for_being_the_wrong_proxy(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Cluster { message, .. } if message.contains(crate::http::CONTROL_REFUSAL)
    )
}

/// Tells if a new client reports its retries by default.
///
/// A client in a job (`YT_JOB_ID` set) does not. The stderr of a job is the
/// diagnostic buffer of the cluster, which has a limit. [`RetryPolicy::loud`]
/// puts the messages back.
pub(crate) fn report_by_default() -> bool {
    !inside_job(std::env::var_os("YT_JOB_ID"))
}

/// A function of its own, and thus a test does not write the process
/// environment.
fn inside_job(job_id: Option<std::ffi::OsString>) -> bool {
    job_id.is_some_and(|id| !id.is_empty())
}

/// Runs `action` until it returns no error, until no attempts stay, or until
/// it returns an error that a retry cannot correct.
///
/// `action` gets a flag that tells if the call is a retry, for the `retry`
/// parameter of a mutating command. Each attempt runs in `observe::attempt`.
/// The function reports retries unless the policy is [`RetryPolicy::quiet`].
pub(crate) fn run<T>(
    policy: RetryPolicy,
    repeatable: Repeatable,
    command: &str,
    mut action: impl FnMut(bool) -> Result<T>,
) -> Result<T> {
    let allowed = match repeatable {
        Repeatable::Never | Repeatable::Heavy => 1,
        _ => policy.attempts,
    };

    let mut attempt = 1;
    loop {
        match crate::observe::attempt(command, attempt, || action(attempt > 1)) {
            Ok(value) => return Ok(value),
            Err(error) => {
                if attempt >= allowed || !is_retriable(&error) {
                    return Err(error);
                }

                let wait = policy.backoff(attempt);
                if policy.report {
                    // The count is of attempts, as in the span. Thus
                    // `attempt == of` is the last attempt.
                    crate::observe::retrying(command, &error, wait, attempt, allowed);
                }
                std::thread::sleep(wait);
                attempt += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Zero backoff, and thus the tests do not sleep.
    fn instant(attempts: u32) -> RetryPolicy {
        RetryPolicy::new(attempts, Duration::ZERO, Duration::ZERO)
    }

    fn cluster_error(code: i64, raw: &str) -> ClientError {
        ClientError::Cluster {
            command: "get".to_owned(),
            code,
            message: "boom".to_owned(),
            raw: raw.to_owned(),
        }
    }

    #[test]
    fn an_unavailable_cluster_is_worth_retrying() {
        // This is the answer of a local cluster while its scheduler connected
        // to the master again.
        assert!(is_retriable(&cluster_error(105, r#"{"code":105}"#)));
    }

    #[test]
    fn a_wrapper_error_is_judged_by_what_is_inside_it() {
        // "Request retries failed" is a wrapper. The cause is one level in.
        let raw = r#"{"code":1,"message":"Request retries failed",
                      "inner_errors":[{"code":105,"message":"Master is not connected"}]}"#;
        assert!(is_retriable(&cluster_error(1, raw)));
    }

    #[test]
    fn a_mistake_is_not_retried() {
        // 500 is a resolve error, and 501 is a node that is there before the
        // request. A retry of one of them only delays the report.
        assert!(!is_retriable(&cluster_error(500, r#"{"code":500}"#)));
        assert!(!is_retriable(&cluster_error(501, r#"{"code":501}"#)));
        assert!(!is_retriable(&cluster_error(1, r#"{"code":1}"#)));
    }

    #[test]
    fn an_unparseable_error_document_is_not_retried() {
        assert!(!is_retriable(&cluster_error(1, "not json at all")));
    }

    #[test]
    fn http_statuses_are_split_by_whether_waiting_helps() {
        let http = |status| ClientError::Http {
            command: "get".to_owned(),
            status,
            body: String::new(),
        };

        assert!(is_retriable(&http(503)));
        assert!(is_retriable(&http(429)));
        assert!(!is_retriable(&http(404)));
        assert!(!is_retriable(&http(401)));
    }

    /// A transport error that has the `io::Error` that `ureq` gives.
    fn transport_error(kind: std::io::ErrorKind, message: &str) -> ClientError {
        ClientError::Transport {
            command: "get".to_owned(),
            source: Box::new(ureq::Error::Io(std::io::Error::new(kind, message))),
        }
    }

    #[test]
    fn a_rejected_certificate_is_not_retried() {
        // This is the answer of a cluster with a corporate CA, when no
        // configuration names that CA. `rustls` wraps its own error in an
        // `io::Error` with `ErrorKind::InvalidData`, and `ureq` passes it
        // through.
        // Five attempts use fifteen seconds to show again that the same roots
        // do not contain the same issuer.
        assert!(!is_retriable(&transport_error(
            std::io::ErrorKind::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        )));

        for rejection in [
            "invalid peer certificate: NotValidForName",
            // The form in which this decision arrives, and the important one.
            // `rustls` renders `InvalidCertificate` with `Display`. For the
            // variants that have a context, `Display for CertificateError`
            // writes a text and not the variant name. The webpki verifier
            // makes only `NotValidForNameContext` for a hostname mismatch.
            // Thus a cluster with a certificate for a different host gives
            // this string, not the string before it.
            "invalid peer certificate: certificate not valid for name \
             \"cluster.example.net\"; certificate is only valid for \
             DnsName(\"other.example.net\")",
        ] {
            assert!(
                !is_retriable(&transport_error(std::io::ErrorKind::InvalidData, rejection)),
                "{rejection}"
            );
        }
    }

    #[test]
    fn a_platform_verifier_that_had_a_bad_afternoon_is_retried() {
        // `rustls-platform-verifier`, which the `platform-verifier` feature
        // enables, maps each error of the functions of the operating system
        // to `CertificateError::Other`. `rustls` renders that with the same
        // `invalid peer certificate:` prefix as a decision. A revocation
        // lookup with a timeout is a condition and not a decision. So is a
        // trust store that the verifier cannot read for a moment. If the
        // client reads it as a decision, the feature changes a temporary
        // problem of the OS into a permanent error.
        for message in [
            "invalid peer certificate: Other(OtherError(TrustStoreUnavailable))",
            "invalid peer certificate: Other(OtherError(RevocationLookupTimedOut))",
            // A message that quotes a settled decision is not that decision.
            "invalid peer certificate: Other(OtherError(\"UnknownIssuer lookup failed\"))",
        ] {
            assert!(
                is_retriable(&transport_error(std::io::ErrorKind::InvalidData, message)),
                "{message}"
            );
        }
    }

    #[test]
    fn a_certificate_that_may_be_one_proxy_out_of_several_is_retried() {
        // A fleet answers round-robin. Thus these are properties of the member
        // that answered, not of the installation. During a rotation some
        // members have a new certificate and some do not. The next connection
        // can get a member with a new certificate. Fifteen seconds is a small
        // cost compared with a report that a good cluster is broken.
        for message in [
            "invalid peer certificate: Expired",
            "invalid peer certificate: NotValidYet",
            "invalid peer certificate: Revoked",
            // A revocation list that the verifier cannot fetch or parse is in
            // the same temporary class.
            "invalid certificate revocation list: ParseError",
            "peer sent no certificates",
        ] {
            assert!(
                is_retriable(&transport_error(std::io::ErrorKind::InvalidData, message)),
                "{message}"
            );
        }
    }

    #[test]
    fn every_other_transport_failure_is_still_retried() {
        // The narrow comparison is the intent. A reset connection is the usual
        // case that this module is for. A TLS error that is not about the
        // certificate is possibly one busy proxy of many.
        for (kind, message) in [
            (
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            ),
            (std::io::ErrorKind::ConnectionRefused, "connection refused"),
            (std::io::ErrorKind::TimedOut, "operation timed out"),
            (std::io::ErrorKind::UnexpectedEof, "unexpected end of file"),
            (
                std::io::ErrorKind::InvalidData,
                "received corrupt message of type Handshake",
            ),
            (
                std::io::ErrorKind::InvalidData,
                "peer misbehaved: TooManyEmptyFragments",
            ),
            // The correct words, the incorrect layer: a body that decompresses
            // to bad data is not a handshake.
            (
                std::io::ErrorKind::Other,
                "invalid peer certificate: UnknownIssuer",
            ),
        ] {
            assert!(is_retriable(&transport_error(kind, message)), "{message}");
        }

        // And an error that did not get to the TLS layer.
        assert!(is_retriable(&ClientError::Transport {
            command: "get".to_owned(),
            source: Box::new(ureq::Error::HostNotFound),
        }));
    }

    #[test]
    fn a_rejected_certificate_costs_one_attempt_and_not_five() {
        let calls = std::cell::Cell::new(0);

        let result: Result<()> = run(instant(5), Repeatable::Freely, "get", |_| {
            calls.set(calls.get() + 1);
            Err(transport_error(
                std::io::ErrorKind::InvalidData,
                "invalid peer certificate: UnknownIssuer",
            ))
        });

        assert!(result.is_err());
        assert_eq!(
            calls.get(),
            1,
            "a certificate is no likelier to be accepted on the fifth try"
        );
    }

    #[test]
    fn asking_again_is_a_different_question_from_waiting() {
        // Two predicates, two questions. Each error for which a wait can help
        // is also one for which a second question can help. For example, the
        // coordinator can give a different name in a minute for a proxy that
        // started again. Thus this direction of the implication must be true
        // on each branch.
        for worth_waiting in [
            ClientError::Transport {
                command: "write_table".to_owned(),
                source: Box::new(ureq::Error::HostNotFound),
            },
            ClientError::Http {
                command: "hosts".to_owned(),
                status: 503,
                body: String::new(),
            },
            cluster_error(2100, r#"{"code":2100}"#),
        ] {
            assert!(is_retriable(&worth_waiting), "{worth_waiting}");
            assert!(worth_asking_again(&worth_waiting), "{worth_waiting}");
        }

        // The case that makes the two predicates necessary: a proxy that
        // refuses a heavy command because of its role. A wait cannot help,
        // because the proxy refuses each subsequent command with the same
        // error. A request to the coordinator for a different proxy is the full
        // correction. `/hosts` lists the proxies that `default_role_filter`
        // selects, and an operator can change that filter. Thus a control
        // proxy can be in the answer.
        let wrong_proxy = ClientError::Cluster {
            command: "write_table".to_owned(),
            code: 1,
            message: "Control proxy may not serve heavy requests with input data".to_owned(),
            raw: r#"{"code":1}"#.to_owned(),
        };
        assert!(!is_retriable(&wrong_proxy), "{wrong_proxy}");
        assert!(worth_asking_again(&wrong_proxy), "{wrong_proxy}");

        // An answer that cannot change is the same for the two predicates. A
        // cluster with no `/hosts` endpoint answers 404 each time. Thus the
        // client remembers the lookup as "this cluster serves its own heavy
        // commands" and does not do it again before each upload.
        for settled in [
            ClientError::Http {
                command: "hosts".to_owned(),
                status: 404,
                body: String::new(),
            },
            ClientError::Decode {
                command: "hosts".to_owned(),
                reason: "not a list of host names".to_owned(),
            },
            ClientError::Config("no proxy".to_owned()),
            cluster_error(500, r#"{"code":500}"#),
        ] {
            assert!(!is_retriable(&settled), "{settled}");
            assert!(!worth_asking_again(&settled), "{settled}");
        }
    }

    #[test]
    fn a_rejected_certificate_is_the_hosts_fault_though_not_worth_waiting_or_asking() {
        // The three predicates are different here. A wait cannot change a
        // decision that the roots and the URL of this client made, and thus
        // `is_retriable` gives `false`. The list of the coordinator was not
        // the problem, and thus `worth_asking_again` also gives `false`.
        //
        // But `NotValidForName` is a decision about the name of one host. The
        // other hosts of the fleet agree with their own names. Thus the pool
        // must remove that host and select a different one. A removal that
        // has one of the other predicates as its condition is the mutation
        // that this test must catch.
        for spelling in [
            "invalid peer certificate: UnknownIssuer",
            "invalid peer certificate: certificate not valid for name \"n0132.example.net\"; \
             certificate is only valid for [\"cluster.example.net\"]",
            "invalid peer certificate: NotValidForName",
        ] {
            let rejected = transport_error(std::io::ErrorKind::InvalidData, spelling);
            assert!(!is_retriable(&rejected), "{spelling}");
            assert!(!worth_asking_again(&rejected), "{spelling}");
            assert!(attributable_to_the_host(&rejected), "{spelling}");
        }

        // For each error for which a second question to the coordinator can
        // help, the host is also the cause. The implication has one direction
        // only, and this direction must be true on each branch.
        for hosts_fault in [
            ClientError::Transport {
                command: "write_table".to_owned(),
                source: Box::new(ureq::Error::HostNotFound),
            },
            ClientError::Http {
                command: "write_table".to_owned(),
                status: 503,
                body: String::new(),
            },
            ClientError::Cluster {
                command: "write_table".to_owned(),
                code: 1,
                message: "Control proxy may not serve heavy requests with input data".to_owned(),
                raw: r#"{"code":1}"#.to_owned(),
            },
        ] {
            assert!(worth_asking_again(&hosts_fault), "{hosts_fault}");
            assert!(attributable_to_the_host(&hosts_fault), "{hosts_fault}");
        }

        // An error about the request keeps the host: the same command is as
        // incorrect at each other proxy in the pool.
        for requests_fault in [
            ClientError::Http {
                command: "write_table".to_owned(),
                status: 404,
                body: String::new(),
            },
            cluster_error(500, r#"{"code":500}"#),
            ClientError::Decode {
                command: "read_table".to_owned(),
                reason: "cut short".to_owned(),
            },
        ] {
            assert!(
                !attributable_to_the_host(&requests_fault),
                "{requests_fault}"
            );
        }
    }

    #[test]
    fn decode_and_config_errors_are_never_retried() {
        assert!(!is_retriable(&ClientError::Config("no proxy".to_owned())));
        assert!(!is_retriable(&ClientError::Decode {
            command: "get".to_owned(),
            reason: "not yson".to_owned(),
        }));
    }

    #[test]
    fn a_transient_failure_is_survived() {
        let calls = RefCell::new(Vec::new());

        let result = run(instant(5), Repeatable::Freely, "get", |is_retry| {
            calls.borrow_mut().push(is_retry);
            if calls.borrow().len() < 3 {
                Err(cluster_error(105, r#"{"code":105}"#))
            } else {
                Ok(42)
            }
        });

        assert_eq!(result.ok(), Some(42));
        // The first attempt is not a retry, and the subsequent attempts are.
        // These values go into the `retry` parameter.
        assert_eq!(*calls.borrow(), vec![false, true, true]);
    }

    #[test]
    fn attempts_are_bounded() {
        let calls = std::cell::Cell::new(0);

        let result: Result<()> = run(instant(3), Repeatable::Freely, "get", |_| {
            calls.set(calls.get() + 1);
            Err(cluster_error(105, r#"{"code":105}"#))
        });

        assert!(result.is_err());
        assert_eq!(calls.get(), 3, "three attempts, not three retries");
    }

    #[test]
    fn a_heavy_command_is_sent_once() {
        for once in [Repeatable::Heavy, Repeatable::Never] {
            let calls = std::cell::Cell::new(0);

            let result: Result<()> = run(instant(5), once, "write_table", |_| {
                calls.set(calls.get() + 1);
                Err(cluster_error(105, r#"{"code":105}"#))
            });

            assert!(result.is_err());
            assert_eq!(
                calls.get(),
                1,
                "{once:?}: heavy commands cannot be retried, whatever the policy says"
            );
        }
    }

    #[test]
    fn a_hopeless_error_stops_immediately() {
        let calls = std::cell::Cell::new(0);

        let result: Result<()> = run(instant(5), Repeatable::Freely, "get", |_| {
            calls.set(calls.get() + 1);
            Err(cluster_error(500, r#"{"code":500}"#))
        });

        assert!(result.is_err());
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn no_retries_means_one_attempt() {
        let calls = std::cell::Cell::new(0);

        let result: Result<()> = run(RetryPolicy::none(), Repeatable::Freely, "get", |_| {
            calls.set(calls.get() + 1);
            Err(cluster_error(105, r#"{"code":105}"#))
        });

        assert!(result.is_err());
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn backoff_doubles_and_then_stops_growing() {
        let policy = RetryPolicy::new(10, Duration::from_secs(1), Duration::from_secs(8));

        assert_eq!(policy.backoff(1), Duration::from_secs(1));
        assert_eq!(policy.backoff(2), Duration::from_secs(2));
        assert_eq!(policy.backoff(3), Duration::from_secs(4));
        assert_eq!(policy.backoff(4), Duration::from_secs(8));
        assert_eq!(policy.backoff(5), Duration::from_secs(8));
        // A shift that is too large for the type must saturate, not panic.
        assert_eq!(policy.backoff(64), Duration::from_secs(8));
        assert_eq!(policy.backoff(u32::MAX), Duration::from_secs(8));
    }

    #[test]
    fn a_job_gets_a_quiet_client_and_a_terminal_a_talkative_one() {
        // The stderr of a worker is the diagnostic buffer of the cluster,
        // which has a limit and also gets the output of the job. The stderr
        // of a launcher is a terminal.
        assert!(inside_job(Some("55aff293-7ef14284-3fe0384-3e07".into())));
        assert!(!inside_job(None));
        // An empty variable is not a job, as `ytsaurus-job` also reads it.
        assert!(!inside_job(Some(String::new().into())));
    }

    #[test]
    fn quiet_changes_the_reporting_and_nothing_else() {
        let policy = RetryPolicy::default();

        assert!(policy.report);
        assert!(!policy.quiet().report);
        assert!(policy.quiet().loud().report);

        // The delays are the same: the change is in the messages only.
        assert_eq!(policy.quiet().attempts, policy.attempts);
        assert_eq!(policy.quiet().backoff(3), policy.backoff(3));
    }

    #[test]
    fn a_policy_always_sends_the_request_at_least_once() {
        assert_eq!(
            RetryPolicy::new(0, Duration::ZERO, Duration::ZERO).attempts,
            1
        );
    }

    #[test]
    fn a_replay_keeps_the_id_and_says_it_is_one() {
        // The cluster refuses a duplicate that is not marked as one:
        // "Duplicate request is not marked as \"retry\"". Thus the flag goes
        // with the ID, and the client does not infer it.
        let original = MutationId::new();
        let replay = original.as_retry();

        assert_eq!(original.as_str(), replay.as_str());
        assert!(!original.is_retry());
        assert!(replay.is_retry());
        assert_eq!(replay.as_retry().as_str(), original.as_str());
    }

    #[test]
    fn mutation_ids_are_unique_and_shaped_like_guids() {
        let ids: std::collections::HashSet<String> =
            (0..10_000).map(|_| MutationId::new().id).collect();
        assert_eq!(
            ids.len(),
            10_000,
            "a repeated ID would deduplicate two different mutations"
        );

        for id in ids.iter().take(100) {
            let groups: Vec<&str> = id.split('-').collect();
            assert_eq!(groups.len(), 4, "{id}");
            for group in groups {
                assert!(!group.is_empty(), "{id}");
                assert!(group.len() <= 8, "{id}");
                assert!(group.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
            }
        }
    }

    #[test]
    fn raw_codes_lists_every_code_outermost_first() {
        let raw = r#"{"code":1,"message":"Error getting mount info","inner_errors":[
            {"code":1,"message":"wrapper","inner_errors":[{"code":500,"message":"no child"}]},
            {"code":3,"message":"timeout"}]}"#;
        assert_eq!(raw_codes(raw), [1, 1, 500, 3]);
    }

    #[test]
    fn raw_codes_drops_a_code_that_does_not_fit_in_i32() {
        let raw = r#"{"code":4294967296,"inner_errors":[{"code":500}]}"#;
        assert_eq!(raw_codes(raw), [500]);
    }

    #[test]
    fn raw_codes_of_a_document_that_is_not_json_is_empty() {
        assert!(raw_codes("").is_empty());
        assert!(raw_codes("<html>bad gateway</html>").is_empty());
    }
}
