//! HTTP transport for the YTsaurus API v4.
//!
//! The source of the protocol is
//! <https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference>:
//!
//! - The address of a command is `/api/v4/<command>`.
//! - `X-YT-Header-Format` gives the encoding of the other `X-YT-*` headers.
//!   This client uses text YSON for all of them.
//! - The parameters of a command are in `X-YT-Parameters`, not in the query
//!   string or in the body. Thus the body is available for the data stream.
//! - The body is the input stream of a command that has one.
//! - `X-YT-Error` gives an error.
//!
//! The proxy can find an error after it starts to send a 200 response. The
//! proxy then puts the error in an `X-YT-Error` trailer, and `ureq` 3.3 gives
//! no trailers. `Client::read_table` finds a truncated stream because the
//! stream is not a complete YSON list fragment. In a streaming read, the
//! decoder gives an error on the truncated record. The client does not find an
//! error in the middle of a stream if the output is correctly formed.
//!
//! A control proxy does not serve a heavy command. Thus a heavy command goes to
//! an address that `/hosts` gives: [`Transport::base_for`] selects the address
//! and [`HeavyProxy`] keeps it. The answer of a control proxy to a heavy
//! command is in [where a heavy command
//! goes](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#where-a-heavy-command-goes).

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use ureq::SendBody;
use ureq::http::HeaderMap;
use ytsaurus_yson::{YsonFormat, YsonValue, to_string};

use crate::error::{ClientError, RedirectRefusal, Result, head, truncate, truncate_bytes};
use crate::retry::{MutationId, Repeatable, RetryPolicy};
use crate::yson_build::{boolean, insert, string};

const HEADER_FORMAT: &str = "X-YT-Header-Format";
const PARAMETERS: &str = "X-YT-Parameters";
const ERROR: &str = "X-YT-Error";
/// The header that gives the target of a redirect. This client reads the
/// header, and `ureq` does not (refer to [`Transport::redirect`]).
const LOCATION: &str = "Location";
/// The maximum number of redirects for one request. After this number, the
/// client reports the chain as a loop. The value is the default of `ureq`.
const MAX_REDIRECTS: usize = 10;

/// The maximum part of a response that a buffered command keeps in memory: 512
/// MiB, counted after the client decompresses the response.
///
/// The limit is large, so that the client does not truncate a table of moderate
/// size. The default of `ureq` truncates such a table and gives no error.
/// [`Client::read_table`](crate::Client::read_table) and
/// [`Client::read_file`](crate::Client::read_file) each have a streaming
/// alternative that keeps nothing, and the error names it ([`body_failure`]).
///
/// The `limit()` of `ureq` counts the bytes on the wire, below the gzip
/// decoder. Thus [`CapReader`] counts above the decoder. The limit applies to
/// the bytes that the client keeps, not to the memory of the process. The `Vec`
/// makes a copy when it grows, so the peak resident set is larger (refer to
/// [response size
/// limits](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#response-size-limits)).
///
/// The limit applies to each read of a response into memory. [`read_capped`]
/// reads for [`Transport::send`], [`Transport::upload`] and the `/hosts` answer
/// in [`Transport::fetch`]. [`error_body`] reads a body that is not 2xx in
/// [`Transport::open`] and [`Transport::fetch`].
const RESPONSE_LIMIT: u64 = 512 * 1024 * 1024;

/// The heavy commands that this crate sends to a heavy proxy, and
/// `read_blob_table`. This crate has no method for `read_blob_table`, but
/// [`Client::raw_command_streaming`](crate::Client::raw_command_streaming) can
/// send it.
///
/// Each command is `isHeavy` in the registry of the driver
/// ([`driver.cpp`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/driver/driver.cpp))
/// and "Heavy" in the [command
/// reference](https://ytsaurus.tech/docs/en/api/commands). The list is not the
/// full registry. `get_job_spec` and other commands are `isHeavy`, but they
/// carry no table data, file data or row data, and a batch accepts them as
/// parts.
///
/// [`is_heavy`] reads the list. A unit test sends each modeled command through
/// a stub control proxy. The test makes sure that the commands that get to the
/// heavy proxy are equal to this list without `read_blob_table`.
const HEAVY: &[&str] = &[
    "read_table",
    "write_table",
    "read_file",
    "write_file",
    "read_blob_table",
    "get_job_input",
    "get_job_stderr",
    "lookup_rows",
    "select_rows",
    "insert_rows",
    "delete_rows",
];

/// Returns `true` if `command` is in [`HEAVY`].
///
/// The redirect advice reads this function.
/// [`BatchRequest::raw`](crate::BatchRequest::raw) also reads it, for the
/// policy of this crate that a batch does not carry bulk data inline. The data
/// types of a command control if the cluster accepts it as a batch part
/// (`batch::NOT_A_BATCH_PART`).
pub(crate) fn is_heavy(command: &str) -> bool {
    HEAVY.contains(&command)
}

/// The header of the W3C trace context, written as the proxy parses it (refer
/// to [`TraceContext`](crate::TraceContext)).
const TRACEPARENT: &str = "traceparent";
/// The vendor state that the standard uses together with `traceparent`. The
/// client sends the two headers together.
const TRACESTATE: &str = "tracestate";

/// The parameter that puts a command in a transaction.
const TRANSACTION_ID: &str = "transaction_id";

/// A PEM file of root certificates. The client uses them to make sure that the
/// cluster is authentic, as an alternative to the Mozilla bundle that `ureq`
/// contains (refer to [`root_certs`]).
#[cfg(feature = "tls")]
const CA_BUNDLE: &str = "YT_CA_BUNDLE";

/// The maximum size of a root bundle. The `/etc/ssl/certs/ca-certificates.crt`
/// of Mozilla is approximately 200 KB. No other limit applies to the read, and
/// [`Client::new`](crate::Client::new) cannot return an error. Without this
/// limit, a very large file that a caller named accidentally uses memory before
/// the client can report it.
#[cfg(feature = "tls")]
const MAX_BUNDLE_BYTES: u64 = 16 * 1024 * 1024;

/// The text of the cluster when a control proxy does not accept a heavy command
/// (`TContext::TryRedirectHeavyRequests`):
/// `Control proxy may not serve heavy requests with input data`.
/// [`crate::retry::worth_asking_again`] reads it. [`refusal_hint`] also reads
/// it, to give the cause of the refusal at the configured address.
pub(crate) const CONTROL_REFUSAL: &str = "may not serve heavy requests";

/// Commands that cannot be in a transaction.
///
/// These commands go to the scheduler and the controller agents, not to the
/// master, and they have no `TTransactionalOptions`. A `transaction_id` on them
/// operates only while the proxy discards parameters that it does not know.
/// `start_operation` is not in the list: an operation can run in a transaction,
/// and then nobody can see its output tables until the launcher commits.
///
/// The options of `execute_batch` (`TExecuteBatchOptions : TMutatingOptions`)
/// have no transactional part, and the cluster ignores a `transaction_id` on
/// the envelope. Thus `Client::execute_batch` puts the `transaction_id` on each
/// part (refer to [batched
/// commands](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#batched-commands)).
const NO_TRANSACTION: &[&str] = &[
    "execute_batch",
    "get_operation",
    "list_operations",
    "list_operation_events",
    "abort_operation",
    "complete_operation",
    "suspend_operation",
    "resume_operation",
    "update_operation_parameters",
    "list_jobs",
    "get_job",
    "get_job_stderr",
    "get_job_input",
    "abort_job",
    "poll_job_shell",
];

/// Commands for which the proxy looks for the `transaction_id` only in its
/// sticky transactions. A client that is bound to a transaction gets an error
/// for them before it sends a request ([`Transport::in_transaction`]).
///
/// The source is `yt/yt/client/driver` at `ytsaurus/ytsaurus@b335ac7`. A
/// command with options that derive from `TTabletTransactionOptions` resolves
/// the ID through `TTabletReadCommandBase::GetClientBase` or
/// `TTabletWriteCommandBase::GetTransaction` (`command-inl.h`). `lock_rows`
/// reads the pool directly (`table_commands.cpp`). A master transaction from
/// `Client::start_transaction` is not in that pool, so the answer to each
/// command is error 11000 ([dynamic tables through
/// HTTP](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#dynamic-tables-over-http)).
/// `advance_consumer` is the name that `advance_queue_consumer` had before.
const STICKY_TRANSACTION_ONLY: &[&str] = &[
    "lookup_rows",
    "select_rows",
    "explain_query",
    "insert_rows",
    "delete_rows",
    "lock_rows",
    "push_queue_producer",
    "advance_queue_consumer",
    "advance_consumer",
];

/// Returns `true` if the transport adds no `transaction_id` to `command`.
/// `Client::execute_batch` also reads this for each part, so that there is only
/// one list.
pub(crate) fn takes_no_transaction(command: &str) -> bool {
    NO_TRANSACTION.contains(&command)
}

/// Applies a list of headers to one of the two builder types.
///
/// `ureq` has different builder types for a request with a body and for a
/// request without a body. Thus one function cannot add headers to the two
/// types, but a macro can.
macro_rules! with_headers {
    ($request:expr $(, $headers:expr)* $(,)?) => {{
        let mut request = $request;
        $(
            for (name, value) in $headers {
                request = request.header(*name, value.as_str());
            }
        )*
        request
    }};
}

/// The form in which the command carries its payload.
pub(crate) enum Payload<'a> {
    /// No request body.
    None,
    /// Raw bytes, for example for `write_file`.
    Bytes(&'a [u8]),
}

/// The request body, in a form that one request can send more than one time.
///
/// A [`SendBody`] of `ureq` is for one use only. Thus, for a redirect, a body
/// must make a new [`SendBody`] for each hop. A redirect asks two questions
/// about the body. The first question is if the client can send it again
/// ([`Outgoing::replayable`]): if not, the result is [`RedirectRefusal::Body`].
/// The second question is if the body gives data to the target
/// ([`Outgoing::carries_data`], refer to [`RedirectRefusal::Payload`]). The
/// client can send an empty slice again, and an empty slice carries no data.
enum Outgoing<'a> {
    /// No body: no `Content-Length` and no `Transfer-Encoding`.
    /// [`Transport::open`] sends this request. `Bytes(&[])` is a body of length
    /// zero, but `Empty` puts nothing on the wire.
    Empty,
    /// Bytes in memory. Thus the client can send them again to the target of a
    /// redirect. Most API v4 commands send an empty slice, and the client sends
    /// it as `Content-Length: 0`.
    Bytes(&'a [u8]),
    /// A body that the client reads while it sends the body:
    /// [`Client::write_table_rows`](crate::Client::write_table_rows) and
    /// [`Client::raw_command_upload`](crate::Client::raw_command_upload). A
    /// reader cannot go back to its start, so the client does not accept a
    /// redirect for this body.
    Stream(&'a mut dyn std::io::Read),
}

impl Outgoing<'_> {
    /// Returns `true` if a redirect on this request can send the same request
    /// again.
    fn replayable(&self) -> bool {
        !matches!(self, Outgoing::Stream(_))
    }

    /// Returns `true` if the body has bytes that a redirect gives to its
    /// target. A body of length zero, for example the body of a `POST create`,
    /// is not data.
    fn carries_data(&self) -> bool {
        match self {
            Outgoing::Empty => false,
            Outgoing::Bytes(bytes) => !bytes.is_empty(),
            Outgoing::Stream(_) => true,
        }
    }
}

/// The maximum time of the full `/hosts` lookup, which is one attempt. It is
/// not the request timeout or the retry policy of the client.
///
/// The lookup comes before the first heavy command, with the mutex locked. An
/// error from it is not fatal: the command goes to the configured address. The
/// policy of the client uses fifteen seconds for a 503 and ten minutes for a
/// proxy that does not answer. After a failed lookup, the client asks again
/// after [`HOSTS_RETRY_AFTER`].
const HOSTS_TIMEOUT: Duration = Duration::from_millis(800);

/// The time for which the configured address serves heavy commands after a
/// lookup that gave no answer. Then the client asks the cluster again.
///
/// A failed heavy command does not start this time: it removes its host from
/// the pool ([`Transport::after_heavy`]), and only an empty pool causes the
/// fallback. If the fallback occurs immediately, the subsequent uploads go to a
/// control proxy that does not accept them. A failed refresh does not start
/// this time also, because the pool continues to route. The client then asks
/// after one more [`HOST_LIST_REFRESH_INTERVAL`] ([`Transport::base_for`]). If
/// not, a slow lookup with the mutex locked delays heavy traffic more than one
/// time each minute.
///
/// The value is short, because it is the time until routing comes back. With
/// it, a broken `/hosts` uses [`HOSTS_TIMEOUT`] a small number of times each
/// minute, not one time for each upload. [`Transport::set_hosts_retry_after`]
/// sets it, so that a test can continue for longer than one window.
const HOSTS_RETRY_AFTER: Duration = Duration::from_secs(10);

/// The maximum age of a `/hosts` answer before a heavy command asks again.
///
/// The [proxy
/// guide](https://ytsaurus.tech/docs/en/user-guide/proxy/http#upload) asks for
/// a new query "every minute or every few queries". The heavy command that
/// finds an expired list does the query, as `THostManager` of the C++ client
/// does. Thus there is no background thread.
/// [`Transport::set_host_list_refresh_interval`] sets the value, so that a test
/// can show its effect.
const HOST_LIST_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// The address to which the cluster wants the client to send heavy commands.
///
/// The client resolves it on the first heavy command and then keeps it current.
/// It does a refresh of an expired answer and removes a failed host
/// ([`Transport::base_for`]). All clones share it (`Client::with_transaction`,
/// `Operation`, the diagnostics client), so that there is one lookup and not
/// one for each command.
#[derive(Debug)]
enum HeavyProxy {
    /// The client did not ask the cluster.
    Unasked,
    /// The answer of `/hosts`. The client keeps all of it and selects from it
    /// at random.
    Pool(HeavyPool),
    /// The client asked the cluster, and the cluster named no proxy that this
    /// client can use. Thus the configured address also serves heavy commands.
    /// The cause is a cluster with one node, an installation with no division
    /// into roles, or a `/hosts` answer that [`heavy_base`] did not accept.
    ///
    /// The client asks again after [`HOST_LIST_REFRESH_INTERVAL`], not after
    /// [`HOSTS_RETRY_AFTER`] as for [`HeavyProxy::FellBack`]. This value also
    /// expires, so that the client does not keep an empty answer from a rolling
    /// restart for all of its life.
    Configured {
        /// The time when the cluster gave this answer.
        asked: Instant,
    },
    /// The lookup gave no answer, or the client removed all hosts of the pool.
    ///
    /// The configured address serves heavy commands until `until`, and then the
    /// client asks the cluster one more time. A thread that waits finds this
    /// value and does not do the failed lookup again. A heavy command also
    /// finds this value after the client removed each proxy of the pool.
    FellBack {
        /// The time to ask again (refer to [`HOSTS_RETRY_AFTER`]). The value is
        /// `None` when no `Instant` can give the end:
        /// `with_hosts_retry_after(Duration::MAX)` is a fallback that does not
        /// end, not a panic.
        until: Option<Instant>,
    },
}

/// The heavy proxies that this client uses at this time.
///
/// As in the official clients (C++ `THostManager`, Go `ProxySet`), the pool is
/// the full `/hosts` answer, and each command selects from it at random. The
/// client removes a host at which a command failed. The subsequent refresh,
/// after [`HOST_LIST_REFRESH_INTERVAL`], makes the pool again with each host
/// that the cluster continues to list. Thus a host that stays bad causes one
/// failed command for each interval. As an alternative, Go keeps a ban list for
/// five minutes.
#[derive(Debug)]
struct HeavyPool {
    /// The base URLs from the last `/hosts` answer that the client can use,
    /// without those that the client removed after that. The list always has a
    /// host: [`HeavyPool::drop_host`] reports an empty pool, and the caller
    /// changes it to [`HeavyProxy::FellBack`].
    hosts: Vec<String>,
    /// The time when the answer with these hosts arrived. Each transport
    /// compares the age with its own interval when it asks, because clones
    /// share this state and can have different intervals. An interval of
    /// `Duration::MAX` does not elapse and does not panic.
    fetched: Instant,
}

impl HeavyPool {
    /// Returns one host of the pool, selected at random.
    ///
    /// Each command selects at random, as the two official clients do. The
    /// selection must spread the load. It is not necessary for the selection to
    /// be unpredictable, so `unique::word` is sufficient. The modulo bias is
    /// negligible.
    fn pick(&self) -> &str {
        let drawn = crate::unique::word(0) % self.hosts.len() as u64;
        &self.hosts[drawn as usize]
    }

    /// Removes a failed host from the pool until a refresh puts it back, and
    /// returns `true` if the pool is not empty.
    ///
    /// The comparison is by value, not by position. Two commands in flight can
    /// go to the same failed host, and the second removal must not remove a
    /// different host. The caller must not ignore `false`. If the caller
    /// ignores it, [`HeavyPool::pick`] divides by zero.
    #[must_use]
    fn drop_host(&mut self, base: &str) -> bool {
        self.hosts.retain(|host| host != base);
        !self.hosts.is_empty()
    }
}

/// The address to which the client sent one command: an address that this
/// client selected from `/hosts`, or the address that the caller configured.
///
/// [`Transport::base_for`] gives this value to [`Transport::after_heavy`]. The
/// address does not show the variant: `/hosts` can list the configured host,
/// and then [`heavy_base`] makes a URL with the same bytes.
enum Destination<'a> {
    /// An address from the `/hosts` pool. The value is owned, because the pool
    /// is possibly not there when the client examines the error.
    Discovered(String),
    /// The address that the caller gave, borrowed from the transport.
    Configured(&'a str),
}

impl Destination<'_> {
    /// The base URL to connect to, for each of the two variants.
    fn address(&self) -> &str {
        match self {
            Self::Discovered(base) => base,
            Self::Configured(base) => base,
        }
    }
}

/// The names from `/hosts` that this client accepts. The rule and its value are
/// in [`heavy_base`].
#[derive(Clone, Debug)]
enum HeavyHosts {
    /// The domain of the configured address, which is the default (refer to
    /// [`same_domain`]).
    SameDomain,
    /// That domain and the domains in this variant. For a cluster at
    /// `cluster.example.net` with a `/hosts` that answers
    /// `n0132-sas.rack7.proxy-zone.net`, the caller adds `proxy-zone.net` and
    /// does not remove the rule (refer to [`under_domain`]).
    Under {
        /// The domains after [`Transport::set_heavy_proxies_under`] normalized
        /// them: lowercase, with no wildcard, scheme, port or unwanted dots,
        /// and with no duplicates.
        domains: Vec<String>,
        /// The entries that the client cannot use: an entry with no dot admits
        /// a full top-level domain. The client keeps them so that
        /// [`Declined::because`] can name them. The setter cannot return an
        /// error, and a removed entry with no name looks like a variable that
        /// the client ignored.
        ignored: Vec<String>,
    },
    /// Each address that `/hosts` gives. The client only makes sure that the
    /// address is a host name and nothing else.
    Anywhere,
    /// Only these names. The comparison ignores case, and it includes a port
    /// only where the two sides give one.
    ///
    /// An empty list admits nothing. [`Transport::set_proxy_discovery`] is the
    /// clear method for "route nowhere".
    Only(Vec<String>),
}

impl HeavyHosts {
    /// Returns `true` if this client can send a token to a discovered host.
    ///
    /// `configured` is the base URL that the caller gave. `discovered` is one
    /// entry of the `/hosts` answer, trimmed and known to be an authority.
    fn admits(&self, configured: &str, discovered: &str) -> bool {
        match self {
            Self::SameDomain => same_domain(host_of(configured), host_of(discovered)),
            Self::Under { domains, .. } => {
                same_domain(host_of(configured), host_of(discovered))
                    || domains
                        .iter()
                        .any(|domain| under_domain(domain, host_of(discovered)))
            }
            Self::Anywhere => true,
            Self::Only(names) => names.iter().any(|name| same_name(name, discovered)),
        }
    }
}

/// Returns `true` if a name that a caller wrote and a discovered name are the
/// same proxy.
///
/// The comparison of the host ignores case, and the comparison includes the
/// port only where the two names give one. `/hosts` answers host names with no
/// port unless `ShowPorts` of the coordinator changes that.
fn same_name(listed: &str, discovered: &str) -> bool {
    let listed = listed.trim();

    if !host_of(listed).eq_ignore_ascii_case(host_of(discovered)) {
        return false;
    }
    match (port_of(listed), port_of(discovered)) {
        (Some(listed), Some(discovered)) => listed == discovered,
        _ => true,
    }
}

/// The cause for which the client did not use a name from `/hosts`.
///
/// The client keeps the cause so that it can report it. A name that the client
/// cannot read shows a broken cluster or a forged answer. A declined name shows
/// a configuration that the operator can change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Declined {
    /// Not a host name. The name is empty, or it has a scheme, a path,
    /// userinfo, whitespace or an incorrect port. Or it has brackets around
    /// text that is not an IPv6 literal.
    Malformed,
    /// A correct name at a location that the configuration of this client does
    /// not include.
    Elsewhere,
}

impl Declined {
    /// The part of a sentence that is necessary for an operator. It changes
    /// with the hosts that the client accepts.
    fn because(self, allowed: &HeavyHosts, configured: &str) -> String {
        match (self, allowed) {
            (Self::Malformed, _) => "is not a host name".to_owned(),
            (Self::Elsewhere, HeavyHosts::Only(_)) => {
                "is not one of the names with_heavy_proxies_in was given".to_owned()
            }
            // The text names the given domains and the ignored entries, so that
            // the operator knows that the client read the configuration.
            (Self::Elsewhere, HeavyHosts::Under { domains, ignored })
                if !domains.is_empty() || !ignored.is_empty() =>
            {
                let mut why = format!("is not under the domain of {}", host_of(configured));
                if !domains.is_empty() {
                    why.push_str(&format!(" or under {}", domains.join(", ")));
                }
                if !ignored.is_empty() {
                    why.push_str(&format!(" (ignored, not a domain: {})", ignored.join(", ")));
                }
                why
            }
            (Self::Elsewhere, _) => {
                format!("is not under the domain of {}", host_of(configured))
            }
        }
    }
}

/// A configured connection to one cluster.
#[derive(Clone)]
pub(crate) struct Transport {
    agent: ureq::Agent,
    /// The address that the caller gave. Each light command goes to this
    /// address. A heavy command also goes to it until the cluster names a
    /// better address.
    base: String,
    /// The address for heavy commands, after the client asked (refer to
    /// [`HeavyProxy`]).
    heavy: Arc<Mutex<HeavyProxy>>,
    /// `true` if the client asks. The value is `false` for a cluster on
    /// loopback (refer to [`is_local`]), and the caller can set the value.
    discovery: bool,
    /// The discovered hosts that the client can use. The default is the domain
    /// of the configured address (refer to [`heavy_base`]).
    hosts: HeavyHosts,
    /// The full time limit for one `/hosts` lookup. The default is
    /// [`HOSTS_TIMEOUT`]. It is a field of its own, not the smaller of this
    /// value and `timeout`. Thus the client can route to a cluster that answers
    /// in 900 ms.
    hosts_timeout: Duration,
    /// The time of a fallback before the client asks the cluster again (refer
    /// to [`HOSTS_RETRY_AFTER`]).
    hosts_retry_after: Duration,
    /// The maximum age of a `/hosts` answer before a heavy command asks again
    /// (refer to [`HOST_LIST_REFRESH_INTERVAL`]).
    host_list_refresh: Duration,
    token: Option<String>,
    retries: RetryPolicy,
    /// The limit for one full attempt of a buffered command, which its redirect
    /// hops share. For a streaming command, the limit applies to each phase
    /// (refer to [`Transport::dispatch`]).
    timeout: Duration,
    /// The maximum part of a response that this client keeps in memory:
    /// [`RESPONSE_LIMIT`], after the client decompresses the response. It is a
    /// field so that tests can get to the limit through
    /// `Transport::set_response_limit`, which is available only with
    /// `cfg(test)`.
    response_limit: u64,
    /// The transaction that the client adds to each command, when the client is
    /// bound to a transaction.
    transaction: Option<String>,
    /// The `traceparent` header, when the caller gave the client a trace.
    trace: Option<String>,
    /// The related `tracestate`. The client sends it without a change when the
    /// trace context had one (refer to [`crate::TraceContext::tracestate`]).
    tracestate: Option<String>,
    /// The headers that identify the caller.
    /// [`Transport::render_caller_headers`] makes them one time, because they
    /// do not change between requests.
    caller: Vec<(&'static str, String)>,
    /// The cause for which the client cannot make the requested TLS
    /// configuration. The cause is a `YT_CA_BUNDLE` that names no readable
    /// file, or a file with no content that parses. The client keeps the cause
    /// until a request can return it as an error ([`Transport::unusable`]). The
    /// type is `String` because a `Transport` is `Clone` and an `io::Error` is
    /// not.
    tls_refused: Option<String>,
}

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transport")
            .field("base", &self.base)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl Transport {
    pub(crate) fn new(proxy: &str, token: Option<String>, timeout: Duration) -> Self {
        let base = if proxy.starts_with("http://") || proxy.starts_with("https://") {
            proxy.trim_end_matches('/').to_owned()
        } else {
            // A host with no scheme means TLS. Only an explicit `http://`
            // selects no TLS, and that is the address form of a local cluster.
            format!("https://{}", proxy.trim_end_matches('/'))
        };

        // There is no report in a job, where stderr is the diagnostic channel
        // of the cluster and not a terminal (refer to
        // `retry::report_by_default`).
        let retries = if crate::retry::report_by_default() {
            RetryPolicy::default()
        } else {
            RetryPolicy::default().quiet()
        };

        let (agent, tls_refused) = build_agent(timeout, configured_bundle());

        let mut transport = Self {
            agent,
            discovery: !is_local(&base),
            hosts: HeavyHosts::SameDomain,
            hosts_timeout: HOSTS_TIMEOUT,
            hosts_retry_after: HOSTS_RETRY_AFTER,
            host_list_refresh: HOST_LIST_REFRESH_INTERVAL,
            base,
            heavy: Arc::new(Mutex::new(HeavyProxy::Unasked)),
            token,
            retries,
            timeout,
            response_limit: RESPONSE_LIMIT,
            transaction: None,
            trace: None,
            tracestate: None,
            caller: Vec::new(),
            tls_refused,
        };
        transport.render_caller_headers();
        transport
    }

    pub(crate) fn set_retries(&mut self, policy: RetryPolicy) {
        self.retries = policy;
    }

    /// Sets the `/hosts` lookup on or off, and discards its results.
    pub(crate) fn set_proxy_discovery(&mut self, enabled: bool) {
        self.discovery = enabled;
        self.forget_heavy();
    }

    /// Lets a discovered host be out of the domain of the configured address.
    pub(crate) fn set_heavy_proxies_anywhere(&mut self, enabled: bool) {
        self.hosts = if enabled {
            HeavyHosts::Anywhere
        } else {
            HeavyHosts::SameDomain
        };
        self.forget_heavy();
    }

    /// Limits the discovered hosts to a list that the caller wrote.
    pub(crate) fn set_heavy_proxies_in(&mut self, names: Vec<String>) {
        self.hosts = HeavyHosts::Only(names);
        self.forget_heavy();
    }

    /// Adds the named domains to the domain rule, and keeps the domain of the
    /// configured address.
    ///
    /// This function normalizes the domains one time: `*.Proxy-Zone.NET. `,
    /// `https://proxy-zone.net` and `proxy-zone.net:443` all become
    /// `proxy-zone.net`. [`same_name`] also accepts a scheme and a port for
    /// [`crate::Client::with_heavy_proxies_in`]. The function removes
    /// duplicates and keeps the first one.
    ///
    /// The function does not use an entry with no dot, for example `net`: such
    /// an entry admits each host in a top-level domain. For the same cause,
    /// [`same_domain`] does not make a domain shorter than two labels. The
    /// entry stays in `ignored` and the refusal names it
    /// ([`Declined::because`]), because this builder cannot return an error.
    /// The function ignores an empty entry and gives no report.
    pub(crate) fn set_heavy_proxies_under(&mut self, domains: Vec<String>) {
        let mut kept: Vec<String> = Vec::with_capacity(domains.len());
        let mut ignored: Vec<String> = Vec::new();

        for domain in &domains {
            // `host_of` comes first, then the dots. `host_of` reads a URL, so
            // if the trim comes first, the dot of `https://proxy-zone.net./`
            // stays.
            let normalised = host_of(domain.trim())
                .trim_start_matches('*')
                .trim_matches('.')
                .to_ascii_lowercase();

            // An empty entry comes from the form of the list, for example a
            // comma at the end of `YT_HEAVY_PROXY_DOMAINS`. A report is not
            // necessary.
            if normalised.is_empty() {
                continue;
            }

            let (into, value) = if normalised.contains('.') {
                (&mut kept, normalised)
            } else {
                (&mut ignored, domain.trim().to_owned())
            };
            if !into.contains(&value) {
                into.push(value);
            }
        }

        self.hosts = HeavyHosts::Under {
            domains: kept,
            ignored,
        };
        self.forget_heavy();
    }

    /// Sets the time limit for one `/hosts` lookup.
    pub(crate) fn set_hosts_timeout(&mut self, timeout: Duration) {
        self.hosts_timeout = timeout;
    }

    /// Sets the time of a fallback before the client asks the cluster again.
    pub(crate) fn set_hosts_retry_after(&mut self, after: Duration) {
        self.hosts_retry_after = after;
    }

    /// Sets the maximum age of a `/hosts` answer before a refresh.
    pub(crate) fn set_host_list_refresh_interval(&mut self, interval: Duration) {
        self.host_list_refresh = interval;
    }

    /// The address that the caller configured. A test uses it to find the
    /// address of a client, and sends nothing to that address.
    #[cfg(test)]
    pub(crate) fn configured_address(&self) -> &str {
        &self.base
    }

    /// The discovered hosts that this transport uses, as a string, so that
    /// [`HeavyHosts`] stays private to this module.
    #[cfg(test)]
    pub(crate) fn heavy_hosts_debug(&self) -> String {
        format!("{:?}", self.hosts)
    }

    /// Decreases the limit of a buffered response, so that a test can get to
    /// it. This function is for tests only: the limit is not a setting.
    #[cfg(test)]
    pub(crate) fn set_response_limit(&mut self, limit: u64) {
        self.response_limit = limit;
    }

    /// Discards the result of discovery, because the rules of discovery
    /// changed.
    ///
    /// The function makes a new `Arc` and does not write through the shared
    /// one. Thus the client that was the source of this clone keeps the result
    /// that it resolved with the rules before the change.
    fn forget_heavy(&mut self) {
        self.heavy = Arc::new(Mutex::new(HeavyProxy::Unasked));
    }

    pub(crate) fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
        // `build_agent` makes the agent, so the agent keeps `max_redirects(0)`.
        // The client also reads the bundle again, so it gets a variable that
        // the caller corrected after the client was built.
        let (agent, tls_refused) = build_agent(timeout, configured_bundle());
        self.agent = agent;
        self.tls_refused = tls_refused;
    }

    pub(crate) fn set_transaction(&mut self, id: Option<String>) {
        self.transaction = id;
    }

    pub(crate) fn transaction(&self) -> Option<&str> {
        self.transaction.as_deref()
    }

    pub(crate) fn set_trace(&mut self, context: &crate::TraceContext) {
        self.trace = Some(context.header());
        self.tracestate = context.tracestate().map(str::to_owned);
        self.render_caller_headers();
    }

    pub(crate) fn trace(&self) -> Option<&str> {
        self.trace.as_deref()
    }

    pub(crate) fn tracestate(&self) -> Option<&str> {
        self.tracestate.as_deref()
    }

    /// Sends a command, and sends it again when the error looks transient.
    ///
    /// `repeatable` gives what the command permits. The client sends a read
    /// again. The client sends a light mutation again with a `mutation_id` that
    /// the cluster uses to find duplicates. The client sends a heavy command
    /// one time, to the proxy that the cluster named for heavy commands.
    pub(crate) fn call(
        &self,
        method: Method,
        command: &str,
        parameters: &YsonValue,
        payload: Payload<'_>,
        repeatable: Repeatable,
    ) -> Result<Vec<u8>> {
        self.call_with(method, command, parameters, payload, repeatable, None)
    }

    /// As [`Transport::call`], with a mutation ID from the caller.
    pub(crate) fn call_with(
        &self,
        method: Method,
        command: &str,
        parameters: &YsonValue,
        payload: Payload<'_>,
        repeatable: Repeatable,
        mutation_id: Option<&MutationId>,
    ) -> Result<Vec<u8>> {
        let mutation_id = match (repeatable, mutation_id) {
            (_, Some(given)) => Some(given.clone()),
            (Repeatable::WithMutationId, None) => Some(MutationId::new()),
            _ => None,
        };

        let stamped = self.in_transaction(command, parameters)?;
        let parameters = stamped.as_ref().unwrap_or(parameters);

        let base = self.base_for(repeatable);
        let sent = crate::retry::run(self.retries, repeatable, command, |is_retry| {
            match &mutation_id {
                Some(id) => {
                    // The ID stays the same for all attempts and only the flag
                    // changes. An ID from the caller is possibly marked as a
                    // replay: a process that started again continues with it.
                    let mut tagged = parameters.clone();
                    insert(&mut tagged, "mutation_id", string(id.as_str()));
                    insert(&mut tagged, "retry", boolean(is_retry || id.is_retry()));
                    self.send(base.address(), method, command, &tagged, &payload)
                }
                None => self.send(base.address(), method, command, parameters, &payload),
            }
        });

        self.after_heavy(repeatable, &base, sent)
    }

    /// Puts the transaction of the client into the parameters of a command.
    ///
    /// Returns `None` when there is nothing to add, so the usual case does not
    /// copy the parameters. One function does this work, so that no command can
    /// run out of the transaction without a report.
    ///
    /// A command that names a transaction keeps it (`commit_transaction` and
    /// the related commands). A command that cannot be in a transaction
    /// ([`NO_TRANSACTION`]) does not change. A command that the proxy resolves
    /// only in its sticky transactions ([`STICKY_TRANSACTION_ONLY`]) gives
    /// [`ClientError::BoundTransaction`], before the heavy-proxy lookup and
    /// before the client sends a request.
    fn in_transaction(&self, command: &str, parameters: &YsonValue) -> Result<Option<YsonValue>> {
        let Some(id) = self.transaction.as_ref() else {
            return Ok(None);
        };

        if takes_no_transaction(command) {
            return Ok(None);
        }

        if let ytsaurus_yson::YsonNode::Map(m) = &parameters.node
            && m.contains_key(TRANSACTION_ID.as_bytes())
        {
            return Ok(None);
        }

        if STICKY_TRANSACTION_ONLY.contains(&command) {
            return Err(ClientError::BoundTransaction {
                command: command.to_owned(),
                transaction: id.clone(),
            });
        }

        let mut tagged = parameters.clone();
        insert(&mut tagged, TRANSACTION_ID, string(id));
        Ok(Some(tagged))
    }

    /// Returns the address to which the client sends one command.
    ///
    /// Each light command goes to the configured address. A heavy command
    /// ([`Repeatable::Heavy`]) goes to a proxy that accepts one. A control
    /// proxy does not, and a balancer is usually in front of control proxies.
    ///
    /// The lookup occurs on the first heavy command, and again on a heavy
    /// command after the refresh interval. The full answer is a pool. Each
    /// heavy command selects a member at random, as `THostManager` (C++) and
    /// `ProxySet` (Go) do. The client removes a failed host until a refresh
    /// ([`Transport::after_heavy`]).
    ///
    /// A refresh with no usable list keeps the pool for one more interval. The
    /// client does not try again after [`HOSTS_RETRY_AFTER`]. That retry delays
    /// heavy traffic at the mutex more than one time each minute, and the pool
    /// makes that answer unnecessary. A cluster that names no usable proxy is
    /// [`HeavyProxy::Configured`] for one interval, so a local cluster
    /// continues to operate. The client reports declined names a maximum of one
    /// time, when the first lookup declines each name
    /// ([`crate::observe::declined`]).
    ///
    /// The mutex stays locked during the lookup and the refresh, so concurrent
    /// heavy commands wait for one answer. Each result sets a time, so the
    /// delay is a maximum of one [`Transport::hosts_timeout`] for each
    /// interval. `fetch` does not use this lock.
    fn base_for(&self, repeatable: Repeatable) -> Destination<'_> {
        if repeatable != Repeatable::Heavy || !self.discovery {
            return Destination::Configured(&self.base);
        }

        let mut resolved = lock(&self.heavy);
        match &mut *resolved {
            HeavyProxy::Pool(pool) => {
                // The refresh comes before the selection, and uses the interval
                // of this transport.
                if pool.fetched.elapsed() >= self.host_list_refresh {
                    match self.usable_hosts() {
                        Ok(hosts) if !hosts.is_empty() => {
                            *pool = HeavyPool {
                                hosts,
                                fetched: Instant::now(),
                            };
                        }
                        // No host is usable, for example in an empty answer
                        // during a rotation. The pool stays for one more
                        // interval.
                        _ => pool.fetched = Instant::now(),
                    }
                }
                return Destination::Discovered(pool.pick().to_owned());
            }
            HeavyProxy::Configured { asked } if asked.elapsed() < self.host_list_refresh => {
                return Destination::Configured(&self.base);
            }
            HeavyProxy::FellBack { until } if until.is_none_or(|until| Instant::now() < until) => {
                return Destination::Configured(&self.base);
            }
            HeavyProxy::Unasked | HeavyProxy::Configured { .. } | HeavyProxy::FellBack { .. } => {}
        }

        // The client reports only the first result. A lookup after an interval
        // declines the same names. A report for each such lookup is the same
        // sentence one time each minute, thus the client does not make it.
        let first_asking = matches!(&*resolved, HeavyProxy::Unasked);

        match self.heavy_hosts() {
            // The usable hosts become the pool. If no host is usable, routing
            // is off, so the client reports the refusals.
            Ok(hosts) => {
                let (usable, refused) = self.admitted(&hosts);

                if usable.is_empty() {
                    *resolved = HeavyProxy::Configured {
                        asked: Instant::now(),
                    };
                    drop(resolved);
                    if first_asking && !refused.is_empty() && self.retries.reports() {
                        crate::observe::declined(&self.base, &refused);
                    }
                    return Destination::Configured(&self.base);
                }

                let pool = HeavyPool {
                    hosts: usable,
                    fetched: Instant::now(),
                };
                let picked = pool.pick().to_owned();
                *resolved = HeavyProxy::Pool(pool);
                Destination::Discovered(picked)
            }
            // A failed lookup is not fatal: the command goes to the configured
            // address. `worth_asking_again` decides if the client asks again
            // soon. A cluster with no `/hosts` endpoint answers 404 each time,
            // but after a timeout a new attempt in a short time is useful. The
            // client examines each of the two decisions again.
            Err(error) => {
                *resolved = if crate::retry::worth_asking_again(&error) {
                    HeavyProxy::FellBack {
                        until: Instant::now().checked_add(self.hosts_retry_after),
                    }
                } else {
                    HeavyProxy::Configured {
                        asked: Instant::now(),
                    }
                };
                Destination::Configured(&self.base)
            }
        }
    }

    /// Divides one `/hosts` answer into the base URLs that this client uses and
    /// the causes for the names that it declines. The usable URLs are first and
    /// the refusals are second.
    fn admitted(&self, hosts: &[String]) -> (Vec<String>, Vec<String>) {
        let mut usable = Vec::new();
        let mut refused = Vec::new();
        for host in hosts {
            match heavy_base(&self.base, host, &self.hosts) {
                Ok(base) => usable.push(base),
                Err(why) => {
                    refused.push(format!("{host:?} {}", why.because(&self.hosts, &self.base)));
                }
            }
        }
        (usable, refused)
    }

    /// A new `/hosts` answer, as the base URLs that this client uses.
    ///
    /// This is the refresh path. It does not collect or report refusals,
    /// because the first lookup reported them.
    fn usable_hosts(&self) -> Result<Vec<String>> {
        Ok(self
            .heavy_hosts()?
            .iter()
            .filter_map(|host| heavy_base(&self.base, host, &self.hosts).ok())
            .collect())
    }

    /// The heavy proxies that the cluster names, with the best first.
    ///
    /// `/hosts` answers a JSON list of host names with no port, in the order of
    /// load ([HTTP proxy
    /// guide](https://ytsaurus.tech/docs/en/user-guide/proxy/http#upload),
    /// [reference](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#hosts)).
    /// The `data` role of the list is a default of the coordinator that an
    /// operator can change. The default is not documented, so the client
    /// examines the list (refer to
    /// [`/hosts`](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#hosts)).
    pub(crate) fn heavy_hosts(&self) -> Result<Vec<String>> {
        let body = self.fetch("/hosts", "hosts")?;

        serde_json::from_str(&body).map_err(|e| ClientError::Decode {
            command: "hosts".to_owned(),
            reason: format!(
                "/hosts did not answer with a list of host names: {e}; body was {}",
                truncate(&body, 200)
            ),
        })
    }

    /// What the error of a heavy command tells about its proxy.
    ///
    /// This applies only to a command that went to a discovered address, as
    /// [`Destination`] shows. An error at the configured address is the
    /// selection of the caller and tells nothing about a lookup.
    ///
    /// - The error names the host:
    ///   `write_table at n0132-sas.example.net:9013: …`.
    /// - An error that is [`crate::retry::attributable_to_the_host`] removes
    ///   the host from the pool, and the subsequent command selects from the
    ///   hosts that stay. The client does not send the command again. Only an
    ///   empty pool causes a fallback to the configured address, which is
    ///   usually a balancer in front of control proxies. An error of the
    ///   request itself, for example a resolve error, keeps the pool.
    ///
    /// [`Transport::open`] returns the body before a read. Thus, when a host
    /// stops in the middle of a stream, the error occurs in the reader of the
    /// caller. The host stays in the pool until a request gives an error at the
    /// head.
    fn after_heavy<T>(
        &self,
        repeatable: Repeatable,
        destination: &Destination<'_>,
        result: Result<T>,
    ) -> Result<T> {
        if repeatable != Repeatable::Heavy {
            return result;
        }
        let Err(error) = result else {
            return result;
        };
        if !self.discovery {
            return Err(refusal_hint(
                error,
                "this client does not route heavy commands: \
                 Client::with_proxy_discovery(true) turns the /hosts lookup on",
            ));
        }

        let base = match destination {
            // The configured address is the selection of the caller, so the
            // client gives a cause only for a proxy that fully declines this
            // command.
            Destination::Configured(_) => {
                let resolved = lock(&self.heavy);
                let why = declined_routing(&resolved);
                return Err(refusal_hint(error, why));
            }
            Destination::Discovered(base) => base,
        };

        if crate::retry::attributable_to_the_host(&error) {
            let mut resolved = lock(&self.heavy);
            if let HeavyProxy::Pool(pool) = &mut *resolved
                && !pool.drop_host(base)
            {
                *resolved = HeavyProxy::FellBack {
                    until: Instant::now().checked_add(self.hosts_retry_after),
                };
            }
        }

        Err(routed_to(error, base))
    }

    /// One attempt, read into memory.
    ///
    /// [`Transport::response_limit`] is the limit of what the client keeps.
    fn send(
        &self,
        base: &str,
        method: Method,
        command: &str,
        parameters: &YsonValue,
        payload: &Payload<'_>,
    ) -> Result<Vec<u8>> {
        // The body is bytes, not a `SendBody`, so that a redirect can send them
        // again ([`Outgoing`]). `None` is an empty slice, which is
        // `Content-Length: 0` on the wire, not `Outgoing::Empty`.
        let body = match payload {
            Payload::None => Outgoing::Bytes(&[]),
            Payload::Bytes(bytes) => Outgoing::Bytes(bytes),
        };
        let mut response = self.dispatch(base, method, command, parameters, body, false)?;

        let status = response.status().as_u16();
        let body = read_capped(command, response.body_mut(), self.response_limit)?;

        if !(200..300).contains(&status) {
            return Err(ClientError::Http {
                command: command.to_owned(),
                status,
                body: truncate_bytes(&body, 400),
            });
        }

        Ok(body)
    }

    /// Sends a command and returns the response body **not read**.
    ///
    /// This function is for `read_table`, for which the response is the data. A
    /// read into a `Vec` first puts a full table in memory, and this function
    /// prevents that.
    ///
    /// The client sends the command one time, with no retry, to a heavy proxy:
    /// [`Repeatable::Heavy`]. For the message, the client reads a body that is
    /// not 2xx up to [`Transport::response_limit`] ([`error_body`]).
    pub(crate) fn open(
        &self,
        method: Method,
        command: &str,
        parameters: &YsonValue,
    ) -> Result<ureq::Body> {
        let stamped = self.in_transaction(command, parameters)?;
        let parameters = stamped.as_ref().unwrap_or(parameters);

        // The call goes through `retry::run` for the span. `Repeatable::Heavy`
        // limits it to one attempt. The span closes when the headers arrive,
        // and the caller reads the body after that.
        let base = self.base_for(Repeatable::Heavy);
        let opened = crate::retry::run(self.retries, Repeatable::Heavy, command, |_| {
            let response = self.dispatch(
                base.address(),
                method,
                command,
                parameters,
                Outgoing::Empty,
                true,
            )?;
            let status = response.status().as_u16();

            if !(200..300).contains(&status) {
                let mut response = response;
                return Err(ClientError::Http {
                    command: command.to_owned(),
                    status,
                    body: error_body(response.body_mut(), self.response_limit),
                });
            }

            Ok(response.into_body())
        });

        self.after_heavy(Repeatable::Heavy, &base, opened)
    }

    /// Sends a command with a request body that the client reads while it sends
    /// the body, and returns the answer.
    ///
    /// This function is for `write_table` from a source larger than memory. The
    /// client reads `rows` one time, so a retry is not possible. The client
    /// always reads the response body, to keep the connection, and returns it
    /// so that a raw command can interpret it.
    pub(crate) fn upload(
        &self,
        method: Method,
        command: &str,
        parameters: &YsonValue,
        rows: &mut dyn std::io::Read,
    ) -> Result<Vec<u8>> {
        let stamped = self.in_transaction(command, parameters)?;
        let parameters = stamped.as_ref().unwrap_or(parameters);

        // One attempt, as in `open`, but the span includes the full transfer. A
        // control proxy does not accept a body that is a data stream, so this
        // command goes to a heavy proxy.
        let base = self.base_for(Repeatable::Heavy);
        let sent = crate::retry::run(self.retries, Repeatable::Heavy, command, |_| {
            let mut response = self.dispatch(
                base.address(),
                method,
                command,
                parameters,
                Outgoing::Stream(&mut *rows),
                true,
            )?;
            let status = response.status().as_u16();

            // The client reads the body for each status: `ureq` keeps a
            // connection in its pool only if the client read the body
            // ([connections](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#connections)).
            // The client reads bytes, because the answer of a raw command can
            // be binary.
            let body = match read_capped(command, response.body_mut(), self.response_limit) {
                Ok(body) => body,
                // An answer that is too large must fail the write:
                // `raw_command_upload` returns this `Vec` as the answer, and an
                // empty `Vec` gives an incorrect report.
                Err(error @ ClientError::ResponseTooLarge { .. }) => return Err(error),
                // The network cut the answer, but the status of the write
                // showed success. An error here fails a completed write.
                Err(_) => Vec::new(),
            };

            if !(200..300).contains(&status) {
                return Err(ClientError::Http {
                    command: command.to_owned(),
                    status,
                    body: truncate_bytes(&body, 400),
                });
            }

            Ok(body)
        });

        self.after_heavy(Repeatable::Heavy, &base, sent)
    }

    /// Gets a path that is not an API v4 command.
    ///
    /// `/hosts` is the only such path. It gets the same items as a command (the
    /// token, the no-TLS guard, the caller headers), but not the timeout and
    /// the retry policy. It has one attempt with a limit of
    /// [`Transport::hosts_timeout`] (the default is [`HOSTS_TIMEOUT`]),
    /// because a heavy command waits for it and holds the lock. A subsequent
    /// heavy command asks again after [`HOSTS_RETRY_AFTER`] when the error is
    /// [`worth_asking_again`](crate::retry::worth_asking_again), and after
    /// [`HOST_LIST_REFRESH_INTERVAL`] if not ([`Transport::base_for`]).
    ///
    /// The request goes to the configured address. The client accepts a
    /// redirect to the same origin. It does not accept a redirect to a
    /// different origin and gives [`ClientError::Redirected`]. For the router,
    /// that error is a cause to ask again.
    ///
    /// The client keeps the answer up to [`Transport::response_limit`], and
    /// reads a body that is not 2xx up to the same limit for the message
    /// ([`error_body`]).
    pub(crate) fn fetch(&self, path: &str, what: &str) -> Result<String> {
        if let Some(error) = self.unusable(&self.base) {
            return Err(error);
        }

        let first = format!("{}{path}", self.base);

        // One attempt, with the time limit of the lookup, which the redirect
        // hops share.
        crate::retry::run(RetryPolicy::none(), Repeatable::Freely, what, |_| {
            let mut url = first.clone();
            let mut hops = 0;
            let deadline = Instant::now().checked_add(self.hosts_timeout);

            // The loop ends at MAX_REDIRECTS, in `redirect`, or at the end of
            // the time limit.
            let mut response = loop {
                let left = remaining(deadline, what)?;
                let response =
                    with_headers!(self.scoped(self.agent.get(&url), false, left), &self.caller)
                        .call()
                        .map_err(|e| ClientError::Transport {
                            command: what.to_owned(),
                            source: Box::new(e),
                        })?;

                match self.redirect(what, &response, &url, &Outgoing::Empty, hops)? {
                    Some(next) => {
                        if let Some(error) = self.unusable(&next) {
                            return Err(error);
                        }
                        url = next;
                        hops += 1;
                    }
                    None => break response,
                }
            };

            let status = response.status().as_u16();
            if !(200..300).contains(&status) {
                return Err(ClientError::Http {
                    command: what.to_owned(),
                    status,
                    body: error_body(response.body_mut(), self.response_limit),
                });
            }

            // As in `send`, a body that the network cut stays a `Transport`
            // error that permits a retry. A body larger than the limit is
            // `ResponseTooLarge`.
            let body = read_capped(what, response.body_mut(), self.response_limit)?;
            String::from_utf8(body).map_err(|e| ClientError::Decode {
                command: what.to_owned(),
                reason: format!("{path} answered with a body that is not UTF-8: {e}"),
            })
        })
    }

    /// Builds and sends one request, and examines the error header of the
    /// cluster.
    ///
    /// The callers are different only in how they use the response body.
    ///
    /// `streaming` removes the end-to-end timeout, so that [`Transport::open`]
    /// and [`Transport::upload`] can move a table for the time that is
    /// necessary. The timeout stays as the limit of each of these phases:
    /// resolve, connect, send the request, get the response headers. Thus a
    /// dead proxy quickly gives an error.
    ///
    /// The client calculates the deadline of a buffered command one time, and
    /// all redirect hops share it. A new timeout for each hop permits
    /// `(MAX_REDIRECTS + 1)` times the requested limit
    /// ([redirects](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#redirects)).
    ///
    /// `base` is the configured address for a light command, or the address
    /// that [`Transport::base_for`] resolved for a heavy command.
    fn dispatch(
        &self,
        base: &str,
        method: Method,
        command: &str,
        parameters: &YsonValue,
        mut body: Outgoing<'_>,
        streaming: bool,
    ) -> Result<ureq::http::Response<ureq::Body>> {
        // The check uses `base`, the address that the client connects to, so
        // that a build with no TLS also declines an `https://` heavy proxy.
        if let Some(error) = self.unusable(base) {
            return Err(error);
        }

        // `mut` because a redirect to the same origin assigns it again below.
        let mut url = format!("{base}/api/v4/{command}");

        let encoded = to_string(parameters, YsonFormat::Text).map_err(|e| ClientError::Decode {
            command: command.to_owned(),
            reason: format!("could not encode parameters: {e}"),
        })?;

        // These headers give what the request asks. `self.caller` identifies
        // the caller. The client applies it together with these headers and
        // does not copy it into them for each request.
        let headers: [(&str, String); 4] = [
            (HEADER_FORMAT, "<format=text>yson".to_owned()),
            (PARAMETERS, encoded),
            ("X-YT-Output-Format", "<format=text>yson".to_owned()),
            ("Content-Type", "application/octet-stream".to_owned()),
        ];

        // Calculated one time for the attempt, not one time for each hop.
        let deadline = self.deadline(streaming);
        // The loop ends because `redirect` gives an error after
        // [`MAX_REDIRECTS`], and before that when the deadline expires.
        let mut hops = 0;

        loop {
            let left = remaining(deadline, command)?;

            // The method and the body stay the same on the hop, for each
            // status. `307` and `308` make this necessary, and the verb of an
            // API v4 command belongs to the command. `redirect` does not accept
            // the hop when the client cannot send the body again.
            let sent = match method {
                // A GET has no body in the types of `ureq`, and no command that
                // this client sends as a GET has one.
                Method::Get => with_headers!(
                    self.scoped(self.agent.get(&url), streaming, left),
                    &headers,
                    &self.caller
                )
                .call(),
                // A new `SendBody` for each hop, because a `SendBody` is for
                // one use only.
                Method::Post | Method::Put => {
                    let request = with_headers!(
                        self.scoped(
                            match method {
                                Method::Put => self.agent.put(&url),
                                _ => self.agent.post(&url),
                            },
                            streaming,
                            left
                        ),
                        &headers,
                        &self.caller
                    );

                    match &mut body {
                        Outgoing::Empty => request.send(SendBody::none()),
                        Outgoing::Bytes(bytes) => request.send(*bytes),
                        Outgoing::Stream(reader) => {
                            request.send(SendBody::from_reader(&mut **reader))
                        }
                    }
                }
            };

            let response = sent.map_err(|e| ClientError::Transport {
                command: command.to_owned(),
                source: Box::new(e),
            })?;

            // This comes before the error of the cluster: with a redirect, this
            // client decides where the request goes. It is not an error.
            if let Some(next) = self.redirect(command, &response, &url, &body, hops)? {
                // The same guard that the first address got, although a
                // redirect to the same origin cannot change the scheme.
                if let Some(error) = tls_unavailable(&next) {
                    return Err(error);
                }
                url = next;
                hops += 1;
                continue;
            }

            // The error of the cluster, which is much more useful than the
            // status.
            if let Some(raw) = header_value(response.headers(), ERROR) {
                return Err(ClientError::from_yt_error(
                    command,
                    response.status().as_u16(),
                    &raw,
                ));
            }

            return Ok(response);
        }
    }

    /// Decides the result of a `3xx`: `Ok(Some(url))` to go to that URL,
    /// `Ok(None)` to use the response as a usual response, `Err` to decline.
    ///
    /// A control proxy answers a heavy read with a `307` to a heavy proxy on a
    /// different host. `ureq` removes `Authorization` on such a redirect, also
    /// with `RedirectAuthHeaders::SameHost`, and the cluster then reports a
    /// correct token as the cause. Thus this client decides, in this sequence
    /// ([redirects](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#redirects)):
    ///
    /// - A redirect that goes out of the origin with credentials gives
    ///   [`RedirectRefusal::Credentials`]. The client accepts a redirect to the
    ///   same origin and sends the token.
    /// - A body that the client cannot send again, to each target, gives
    ///   [`RedirectRefusal::Body`]. If the client sends the request to the
    ///   target, the request writes no rows and reports success.
    /// - A redirect that goes out of the origin with data gives
    ///   [`RedirectRefusal::Payload`], with or without a token. A body of
    ///   length zero is not data.
    /// - More than [`MAX_REDIRECTS`] hops give [`RedirectRefusal::TooMany`].
    ///
    /// A `3xx` with no `Location`, or with one that the client cannot resolve,
    /// stays a usual [`ClientError::Http`].
    fn redirect(
        &self,
        command: &str,
        response: &ureq::http::Response<ureq::Body>,
        request_url: &str,
        body: &Outgoing<'_>,
        hops: usize,
    ) -> Result<Option<String>> {
        let status = response.status();
        if !status.is_redirection() {
            return Ok(None);
        }

        let Some(location) = header_value(response.headers(), LOCATION) else {
            return Ok(None);
        };
        // The client resolves the target first, so that the origin comparison
        // has an origin and the message names a host also for
        // `Location: /api/v4/…`.
        let Some(target) = resolve(request_url, &location) else {
            return Ok(None);
        };

        let refused = |refusal| {
            Err(ClientError::Redirected {
                command: command.to_owned(),
                status: status.as_u16(),
                location: target.clone(),
                refusal,
                heavy: is_heavy(command),
            })
        };

        // The two origin rules use this value.
        let elsewhere = !same_origin(request_url, &target);

        // Credentials come first: this cause is the most necessary for a
        // caller.
        if self.token.is_some() && elsewhere {
            return refused(RedirectRefusal::Credentials);
        }
        if !body.replayable() {
            return refused(RedirectRefusal::Body);
        }
        // Without a token, the rows must also not go to a host that nobody
        // named.
        if elsewhere && body.carries_data() {
            return refused(RedirectRefusal::Payload);
        }
        if hops >= MAX_REDIRECTS {
            return refused(RedirectRefusal::TooMany);
        }

        Ok(Some(target))
    }

    /// The headers that identify the caller, not the request.
    ///
    /// They belong to each request, `/hosts` also, and not to a command. The
    /// trace context goes on each attempt with the same span ID, because the
    /// retries are one logical call. The transport makes the headers when it is
    /// built or when its trace is set, because nothing in them changes between
    /// requests.
    fn render_caller_headers(&mut self) {
        let mut headers = Vec::new();
        if let Some(token) = &self.token {
            headers.push(("Authorization", format!("OAuth {token}")));
        }
        if let Some(trace) = &self.trace {
            headers.push((TRACEPARENT, trace.clone()));
        }
        // Only together with `traceparent`: a `tracestate` alone names no
        // trace.
        if let (Some(_), Some(state)) = (&self.trace, &self.tracestate) {
            headers.push((TRACESTATE, state.clone()));
        }
        self.caller = headers;
    }

    /// The cause for which the client can send no request, if the cause was
    /// known before the first request.
    ///
    /// One cause is a crate built without the `tls` feature and an `https://`
    /// address. The other cause is a `YT_CA_BUNDLE` that named a file that is
    /// not root certificates. The report is a sentence that names the cause,
    /// not a handshake error. A declined bundle has an effect only on
    /// `https://`.
    ///
    /// `base` is the address that the client connects to. For a heavy command
    /// it is the address that `/hosts` named, so the client also declines a
    /// discovered `https://` proxy.
    fn unusable(&self, base: &str) -> Option<ClientError> {
        if let Some(error) = tls_unavailable(base) {
            return Some(error);
        }

        match &self.tls_refused {
            Some(why) if base.starts_with("https://") => Some(ClientError::Config(why.clone())),
            _ => None,
        }
    }

    /// The time by which one attempt of a command must be complete.
    ///
    /// Returns `None` for a streaming transfer, which has a limit for each
    /// phase. Returns `None` also for a timeout that no `Instant` can give,
    /// where the `timeout_global` of the agent is the limit.
    fn deadline(&self, streaming: bool) -> Option<Instant> {
        if streaming {
            return None;
        }
        Instant::now().checked_add(self.timeout)
    }

    /// Sets the limits of one request. The limit is the time that stays of the
    /// deadline of the command, or the limits for each phase of a streaming
    /// transfer.
    ///
    /// A streaming request has no end-to-end deadline and keeps the same limit
    /// on each phase before the data: DNS, connect, send, response headers. A
    /// buffered request gets `left`, the time that stays of the deadline of
    /// [`Transport::dispatch`].
    fn scoped<Any>(
        &self,
        request: ureq::RequestBuilder<Any>,
        streaming: bool,
        left: Option<Duration>,
    ) -> ureq::RequestBuilder<Any> {
        if !streaming {
            return match left {
                Some(left) => request.config().timeout_global(Some(left)).build(),
                // There is no deadline to divide: the global timeout of the
                // agent applies.
                None => request,
            };
        }
        request
            .config()
            .timeout_global(None)
            .timeout_resolve(Some(self.timeout))
            .timeout_connect(Some(self.timeout))
            .timeout_send_request(Some(self.timeout))
            .timeout_recv_response(Some(self.timeout))
            .build()
    }
}

/// Gets the lock, also from a thread that panicked while it held the lock.
///
/// The lock guards an address in a cache, which a panic does not change. It is
/// not necessary to poison a client for that.
fn lock(heavy: &Mutex<HeavyProxy>) -> MutexGuard<'_, HeavyProxy> {
    heavy
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Changes a host from `/hosts` into a base URL, or declines it.
///
/// `/hosts` answers host names only, and this client decides each other part of
/// the address. A forged or incorrect answer can send an upload and the token
/// to a different location. The rules are:
///
/// - The scheme comes only from the configured address. The client declines a
///   name with a scheme, so `http://` cannot downgrade an `https://` client.
/// - The client declines `/`, `@`, `://`, `?`, `#` and whitespace
///   (`real.example.net@evil.example.net` has the host `evil.example.net`).
/// - A name with no port gets the configured port. A name usually has no port
///   (`ShowPorts` of the coordinator).
/// - The name must be one host and a maximum of one port, with brackets only
///   around an IPv6 literal. `ureq` 3.3 passes `[n0132.example.com]` to the
///   resolver.
/// - The name must be where `allowed` permits: by default the configured host
///   or its parent domain ([`same_domain`]).
///
/// The domain rule is a guard against an incorrectly typed name, not a
/// credential boundary. An attacker that controls `/hosts` can read the token,
/// and a suffix rule admits each tenant of a hosting platform.
/// `HeavyHosts::Only` is the boundary ([which names are
/// used](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#which-names-from-hosts-are-used)).
/// The client ignores a declined name. After a fully declined answer it uses
/// the configured address, with a maximum of one [`crate::observe::declined`].
fn heavy_base(
    configured: &str,
    host: &str,
    allowed: &HeavyHosts,
) -> std::result::Result<String, Declined> {
    let host = host.trim();

    if host.is_empty()
        || host.contains("://")
        || host.contains('/')
        || host.contains('@')
        || host.contains(['?', '#'])
        || host.chars().any(char::is_whitespace)
        || !is_authority(host)
    {
        return Err(Declined::Malformed);
    }

    if !allowed.admits(configured, host) {
        return Err(Declined::Elsewhere);
    }

    let scheme = if configured.starts_with("https://") {
        "https://"
    } else {
        "http://"
    };

    Ok(match (has_port(host), port_of(configured)) {
        (false, Some(port)) => format!("{scheme}{host}:{port}"),
        _ => format!("{scheme}{host}"),
    })
}

/// Returns `true` if a name from `/hosts` is one host and a maximum of one
/// port.
///
/// A name in brackets must contain an IPv6 literal. `ureq` 3.3 removes brackets
/// only from an IPv6 literal, so `[n0132.example.com]evil` does not resolve. In
/// a name with no brackets, a colon starts a port of digits. This rule also
/// declines an IPv6 literal with no brackets, for example `2a02:6b8::2`.
fn is_authority(host: &str) -> bool {
    match host.strip_prefix('[') {
        Some(rest) => match rest.split_once(']') {
            Some((literal, tail)) => {
                literal.parse::<std::net::Ipv6Addr>().is_ok()
                    && (tail.is_empty() || tail.strip_prefix(':').is_some_and(is_port))
            }
            None => false,
        },
        None => match host.split_once(':') {
            Some((name, port)) => !name.is_empty() && is_port(port),
            None => true,
        },
    }
}

/// Returns `true` if the text after a colon is a port and nothing else.
fn is_port(port: &str) -> bool {
    !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
}

/// Returns `true` if `discovered` is in the same domain as `configured`.
///
/// The shared domain is the configured host without its leftmost label, and it
/// always has a minimum of two labels. `cluster.example.net` admits
/// `n0132-sas.example.net` and `n0132-sas.cluster.example.net`, and declines
/// `cluster.example.net.evil.com`. `example.net` admits only itself and the
/// names below it. The value of the rule is in [`heavy_base`].
///
/// A configured name with no dot, for example `YT_PROXY=hume` or a short
/// Kubernetes service name, has no parent domain. Thus the function looks for
/// it as a label of the discovered name that is not the leftmost label. `hume`
/// admits `n0008-sas.hume.yt.example.net` and `n0008-sas.hume`, and declines
/// `hume.evil.com`. Without this rule, the client declines the full `/hosts`
/// answer of a real installation.
///
/// A literal IP address has no domain, so it admits only itself.
fn same_domain(configured: &str, discovered: &str) -> bool {
    let configured = configured.to_ascii_lowercase();
    let discovered = discovered.to_ascii_lowercase();

    if configured == discovered {
        return true;
    }
    if configured.parse::<std::net::IpAddr>().is_ok()
        || discovered.parse::<std::net::IpAddr>().is_ok()
    {
        return false;
    }

    let domain = match configured.split_once('.') {
        // The parent domain, which always has a minimum of two labels.
        Some((_, parent)) if parent.contains('.') => parent,
        Some(_) => configured.as_str(),
        // A cluster name with no dot is a label of the discovered name. It is
        // not the leftmost label, which is the position of the name of the
        // proxy.
        None => {
            return discovered
                .split('.')
                .skip(1)
                .any(|label| label == configured);
        }
    };

    discovered == domain || discovered.ends_with(&format!(".{domain}"))
}

/// Returns `true` if `discovered` is in a domain that the caller added.
///
/// This is the simple suffix rule, not the rule of [`same_domain`]. The caller
/// wrote a domain, not a host, so `proxy-zone.net` admits
/// `n0132-sas.rack7.proxy-zone.net` and itself, and nothing else. `domain` is
/// normalized and not empty ([`Transport::set_heavy_proxies_under`]). The limit
/// of a suffix rule in [`heavy_base`] also applies.
fn under_domain(domain: &str, discovered: &str) -> bool {
    let discovered = discovered.to_ascii_lowercase();

    discovered == domain || discovered.ends_with(&format!(".{domain}"))
}

/// Returns `true` if an authority names a port.
fn has_port(authority: &str) -> bool {
    match authority.split_once(']') {
        Some((_, rest)) => rest.starts_with(':'),
        None => authority.contains(':'),
    }
}

/// The port of a base URL, if the URL names one.
fn port_of(base: &str) -> Option<&str> {
    let authority = authority_of(base);
    let port = match authority.split_once(']') {
        Some((_, rest)) => rest.strip_prefix(':')?,
        None => authority.split_once(':').map(|(_, port)| port)?,
    };
    (!port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())).then_some(port)
}

/// The `host:port` of a base URL, which is the name that an error gives.
///
/// The function removes userinfo: userinfo can contain a password, and
/// [`port_of`] finds no port in `pass@host:8000`.
fn authority_of(base: &str) -> &str {
    let authority = base
        .split_once("://")
        .map_or(base, |(_, rest)| rest)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    authority.rsplit_once('@').map_or(authority, |(_, h)| h)
}

/// The cause for which the configured address served a heavy command.
///
/// There is one clause for each state, for [`refusal_hint`]. The clause names
/// the setting that changes the answer. The refusal of the cluster does not
/// tell that this client declined the names from `/hosts`.
fn declined_routing(state: &HeavyProxy) -> &'static str {
    match state {
        HeavyProxy::Configured { .. } => {
            "/hosts named no heavy proxy this client would use — \
             Client::with_heavy_proxies_under([…]) or YT_HEAVY_PROXY_DOMAINS \
             names the domain they are in, Client::with_heavy_proxies_in([…]) \
             names the proxies themselves, and \
             Client::with_heavy_proxies_anywhere(true) or \
             YT_HEAVY_PROXIES_ANYWHERE=1 allows any name it refused"
        }
        HeavyProxy::FellBack { .. } => {
            "the heavy proxies /hosts named have all just failed, \
             so this went to the configured address for a moment"
        }
        HeavyProxy::Unasked | HeavyProxy::Pool(_) => "this client did not route this command",
    }
}

/// Adds the sentence that the refusal of a control proxy does not contain.
///
/// Only for [`CONTROL_REFUSAL`], the one error that is about the proxy that the
/// client asked. The function adds the sentence to the message and makes no new
/// variant. Thus a caller can continue to match the text of the cluster.
fn refusal_hint(error: ClientError, why: &str) -> ClientError {
    match error {
        ClientError::Cluster {
            command,
            code,
            message,
            raw,
        } if message.contains(CONTROL_REFUSAL) => ClientError::Cluster {
            command,
            code,
            message: format!("{message} ({why})"),
            raw,
        },
        other => other,
    }
}

/// The response limit, applied where the bytes collect.
///
/// The `limit()` of `ureq` counts the bytes that arrive on the wire.
/// `CapReader` counts the bytes that come out of the decoder, which are the
/// bytes that the client keeps ([response size
/// limits](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#response-size-limits)).
///
/// The reader reads one byte more than the bytes that stay, so it sees an
/// overrun and does not keep it. It gives `ureq::Error::BodyExceedsLimit` as
/// the wire limit does, so [`body_failure`] uses the two equally. The reader
/// accepts a body of `limit` decoded bytes. The wire limit must have space for
/// that body in compressed form ([`wire_budget`]).
struct CapReader<R> {
    reader: R,
    /// The limit, kept for the error. `left` is the part of the limit that is
    /// not used.
    limit: u64,
    left: u64,
}

impl<R> CapReader<R> {
    fn new(reader: R, limit: u64) -> Self {
        CapReader {
            reader,
            limit,
            left: limit,
        }
    }
}

impl<R: std::io::Read> std::io::Read for CapReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // One byte more than the reader can keep shows the difference between
        // "ended at the limit" and "went past the limit". The reader does not
        // return that byte.
        let room = self.left.saturating_add(1).min(buf.len() as u64) as usize;
        let read = self.reader.read(&mut buf[..room])?;

        if read as u64 > self.left {
            return Err(ureq::Error::BodyExceedsLimit(self.limit).into_io());
        }

        self.left -= read as u64;
        Ok(read)
    }
}

/// The number of bytes that `ureq` can transfer for a memory limit of `limit`.
///
/// This is the backstop below [`CapReader`], which counts decoded bytes. A
/// chunked stream of empty deflate stored blocks (`00 00 00 ff ff`) decodes to
/// nothing. Without a wire limit, `flate2` loops in one `read` that does not
/// return. `an_endless_body_that_decodes_to_nothing_is_still_bounded` does a
/// check of it for [`read_capped`], and
/// `an_endless_error_body_that_decodes_to_nothing_is_still_bounded` for
/// [`error_body`].
///
/// The value cannot be `limit`. Deflate makes incompressible input larger, so
/// the largest permitted body is larger than the limit on the wire. The budget
/// is the `deflateBound` of zlib (`n + n/8 + n/64 + 5`) with 64 bytes for the
/// gzip header and trailer (18) and the rounding of shifts. At
/// [`RESPONSE_LIMIT`] that is 612 368 448 wire bytes. The client declines an
/// encoder that makes the data larger than `deflateBound`, which is the safe
/// direction.
fn wire_budget(limit: u64) -> u64 {
    limit
        .saturating_add(limit >> 3)
        .saturating_add(limit >> 6)
        .saturating_add(64)
}

/// Reads a buffered response body, with a limit of [`RESPONSE_LIMIT`] *decoded*
/// bytes.
///
/// [`CapReader`] is the limit that the caller gets, above the decoder. The
/// limit that `ureq` gets is the backstop below it ([`wire_budget`]).
fn read_capped(command: &str, body: &mut ureq::Body, limit: u64) -> Result<Vec<u8>> {
    use std::io::Read;

    let transferred = wire_budget(limit);
    let mut reader = CapReader::new(body.with_config().limit(transferred).reader(), limit);

    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .map_err(|e| body_failure(command, limit, e.into()))?;

    Ok(bytes)
}

/// The message that a body that is not 2xx gives to [`ClientError::Http`]. The
/// function reads up to `limit` decoded bytes, the limit of each other read
/// ([`RESPONSE_LIMIT`]).
///
/// The status decided the result, so this function returns no error: a body
/// that the network cut gives the bytes that arrived. [`wire_budget`] sets the
/// limit of the transfer below the decoder, as in [`read_capped`]. When the
/// client reads a body to its end, `ureq` keeps the connection in its pool
/// ([connections](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#connections)).
/// When the read stops before the end, `ureq` discards the connection.
fn error_body(body: &mut ureq::Body, limit: u64) -> String {
    let wire = body.with_config().limit(wire_budget(limit)).reader();
    render_error_body(wire, limit)
}

/// Reads a maximum of `limit` decoded bytes of `reader` through [`CapReader`]
/// and renders the first 400 of them.
///
/// The function changes only the shown bytes to text, so a body that is not
/// UTF-8 costs no more than the bytes read. A body that the function reads to
/// its end goes to [`truncate_bytes`]. That function gives the length in bytes
/// when it does not show the full body. A read that stopped before the end ends
/// with a note that gives the cause and the quantity read:
///
/// - `cut at {limit} bytes, the rest unread`: more than `limit` decoded bytes.
/// - `cut after {n} bytes on the wire, {m} decoded, the rest unread`: more than
///   the wire limit below the decoder, which reports a limit that is not
///   `limit`.
/// - `{m} bytes read, then: {error}`: each other error, for example a
///   connection cut in the middle of the body.
fn render_error_body(reader: impl std::io::Read, limit: u64) -> String {
    use std::io::Read;

    let mut bytes = Vec::new();
    let read = CapReader::new(reader, limit).read_to_end(&mut bytes);
    let decoded = bytes.len();

    let note = match read.map_err(ureq::Error::from) {
        Ok(_) => return truncate_bytes(&bytes, 400),
        Err(ureq::Error::BodyExceedsLimit(cap)) if cap == limit => {
            format!("cut at {limit} bytes, the rest unread")
        }
        Err(ureq::Error::BodyExceedsLimit(wire)) => {
            format!("cut after {wire} bytes on the wire, {decoded} decoded, the rest unread")
        }
        Err(error) => format!("{decoded} bytes read, then: {error}"),
    };
    format!("{}… ({note})", head(&bytes, 400).text)
}

/// Gives the error of a buffered response body, and the item that caused it.
///
/// A connection that the network cut while the body arrived stays a
/// [`ClientError::Transport`]. A retry is possible where the command permits
/// it, and for a heavy command the error is a cause to remove the host.
///
/// A body larger than the limit arrives as `ureq::Error::BodyExceedsLimit`,
/// which is not an `Io` error. The `retry` predicates read it as an error that
/// permits a retry and that the host caused. As a result, a
/// [`Client::read_file`](crate::Client::read_file) larger than the limit
/// removes the good proxies from the pool. Thus the error becomes
/// [`ClientError::ResponseTooLarge`], with no retry and no host as the cause.
/// It carries `limit`, the memory limit, not the wire budget of `ureq`.
fn body_failure(command: &str, limit: u64, error: ureq::Error) -> ClientError {
    if matches!(error, ureq::Error::BodyExceedsLimit(_)) {
        return ClientError::ResponseTooLarge {
            command: command.to_owned(),
            limit,
        };
    }

    ClientError::Transport {
        command: command.to_owned(),
        source: Box::new(error),
    }
}

/// Names the proxy to which a routed command went.
///
/// `write_table: transport error: io: Connection refused` names no address that
/// the caller wrote, because the client selected the address from `/hosts`.
/// This applies only to a routed command. It is not necessary to name the
/// configured address.
fn routed_to(error: ClientError, base: &str) -> ClientError {
    let at = format!(" at {}", authority_of(base));

    match error {
        ClientError::Transport { command, source } => ClientError::Transport {
            command: command + &at,
            source,
        },
        ClientError::Cluster {
            command,
            code,
            message,
            raw,
        } => ClientError::Cluster {
            command: command + &at,
            code,
            message,
            raw,
        },
        ClientError::Http {
            command,
            status,
            body,
        } => ClientError::Http {
            command: command + &at,
            status,
            body,
        },
        ClientError::Decode { command, reason } => ClientError::Decode {
            command: command + &at,
            reason,
        },
        // `ResponseTooLarge` gets no host: `error::streaming_advice` compares
        // the full command name to offer the streaming alternative, and the
        // size does not change with the host.
        // `a_response_too_large_keeps_the_way_past_it` does a check of this
        // arm.
        error @ ClientError::ResponseTooLarge { .. } => error,
        // No other variant carries a command. An `Io` names a local path and a
        // `Config` names the build. An `OperationFailed` is the decision of the
        // scheduler, not of one proxy.
        other => other,
    }
}

/// Returns `true` if `base` names a cluster on this machine, or a tunnel to
/// one.
///
/// The client does not ask such a cluster for heavy proxies. An installation
/// with one node has none. Also, the address that a cluster publishes for
/// itself is not reachable through a port mapping or a tunnel (a Docker cluster
/// at `localhost:8000` knows itself by the address of the container).
/// `Client::with_proxy_discovery` overrides this decision in the two
/// directions.
fn is_local(base: &str) -> bool {
    let host = host_of(base);

    if let Ok(address) = host.parse::<std::net::IpAddr>() {
        // `0.0.0.0` is not loopback, but it is also not the address of a
        // different host.
        return address.is_loopback() || address.is_unspecified();
    }

    host.eq_ignore_ascii_case("localhost")
}

/// The host of a base URL, without scheme, port or path.
///
/// The function does not use `split(':')`, because of IPv6 literals in
/// brackets, for example `http://[::1]:8000`.
fn host_of(base: &str) -> &str {
    let authority = base
        .split_once("://")
        .map_or(base, |(_, rest)| rest)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);

    match authority.strip_prefix('[') {
        Some(literal) => literal.split(']').next().unwrap_or_default(),
        None => authority.split(':').next().unwrap_or_default(),
    }
}

/// The time that stays of `deadline` for the subsequent request.
///
/// Returns `Ok(None)` when there is no deadline, and `Err` after the deadline.
/// The error is the one that `ureq` gives for a global timeout. Thus the caller
/// gets the same answer when the time ends in a request and when it ends
/// between redirect hops.
fn remaining(deadline: Option<Instant>, command: &str) -> Result<Option<Duration>> {
    let Some(deadline) = deadline else {
        return Ok(None);
    };

    match deadline.checked_duration_since(Instant::now()) {
        Some(left) if !left.is_zero() => Ok(Some(left)),
        _ => Err(ClientError::Transport {
            command: command.to_owned(),
            source: Box::new(ureq::Error::Timeout(ureq::Timeout::Global)),
        }),
    }
}

/// The one function that configures the agent, so that a change of the timeout
/// builds the agent again with the same configuration.
///
/// `ureq` accepts no redirect (`max_redirects(0)` returns the `3xx` as a usual
/// response). The decision uses the credentials, the origin and the body
/// together, and no `ureq` setting gives that, so [`Transport::redirect`]
/// decides. `RedirectAuthHeaders::SameHost` does not help, because the redirect
/// from a control proxy to a heavy proxy goes to a different host.
///
/// `named` is the bundle to trust: [`configured_bundle`] in production. It is a
/// parameter so that tests do not write the environment. The function returns
/// what it cannot apply and gives no error, because this occurs while the
/// caller builds a client. [`Transport::unusable`] reports it. A build without
/// TLS ignores `named`.
#[cfg_attr(not(feature = "tls"), allow(unused_variables))]
fn build_agent(timeout: Duration, named: Option<&Path>) -> (ureq::Agent, Option<String>) {
    #[allow(unused_mut)]
    let mut builder = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        // A response that is not 2xx stays a usual response, so that the client
        // can read the X-YT-Error header from it.
        .http_status_as_error(false)
        // This client decides about redirects, in `Transport::redirect`.
        .max_redirects(0);

    #[allow(unused_mut)]
    let mut refused = None;

    #[cfg(feature = "tls")]
    match root_certs(named) {
        Ok(Some(tls)) => builder = builder.tls_config(tls),
        Ok(None) => {}
        Err(why) => refused = Some(why),
    }

    (builder.build().into(), refused)
}

/// The bundle that the environment of this process names, read one time.
///
/// The function uses [`std::env::var_os`] and not `var`, so that a path that is
/// not UTF-8 does not read as unset. A build without TLS names nothing.
#[cfg(feature = "tls")]
fn configured_bundle() -> Option<&'static Path> {
    static NAMED: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();

    NAMED
        .get_or_init(|| std::env::var_os(CA_BUNDLE).map(std::path::PathBuf::from))
        .as_deref()
}

#[cfg(not(feature = "tls"))]
fn configured_bundle() -> Option<&'static Path> {
    None
}

/// The roots against which the client examines the certificate of the cluster.
///
/// `None` keeps the default of `ureq`: the Mozilla bundle that `webpki-roots`
/// compiles in. That stays the default. For a corporate CA there are two
/// methods, as in the `yt` CLI and the Go SDK. [`CA_BUNDLE`] names a PEM file.
/// The `platform-verifier` feature trusts the store of the operating system.
/// When the two are set, the bundle has priority.
///
/// The function parses the configured bundle one time for each process, because
/// the client builds agents frequently ([`Transport::set_timeout`], each
/// transaction). The cache keeps only success. An error is, for example, a file
/// that changes during the first `Client::new`. After an error, the subsequent
/// construction tries again, and the error does not stay for the life of the
/// process. The function parses each other path, which only tests pass,
/// immediately.
#[cfg(feature = "tls")]
fn root_certs(named: Option<&Path>) -> Result<Option<ureq::tls::TlsConfig>, String> {
    static CONFIGURED: std::sync::OnceLock<Option<ureq::tls::TlsConfig>> =
        std::sync::OnceLock::new();

    if named == configured_bundle() {
        if let Some(roots) = CONFIGURED.get() {
            return Ok(roots.clone());
        }

        let roots = roots_for(named)?;
        // A race causes no damage: the two threads parsed the same file.
        let _ = CONFIGURED.set(roots.clone());
        return Ok(roots);
    }

    roots_for(named)
}

/// The selection itself, in a function of its own so that a test does not write
/// the environment of the process.
#[cfg(feature = "tls")]
fn roots_for(named: Option<&Path>) -> Result<Option<ureq::tls::TlsConfig>, String> {
    match named {
        // `YT_CA_BUNDLE=` means "off", not a file with an empty name.
        Some(path) if !names_nothing(path) => bundle(path).map(Some),
        _ => Ok(platform_roots()),
    }
}

/// Returns `true` if a variable that is set names no file.
///
/// `YT_CA_BUNDLE=` and `YT_CA_BUNDLE="   "` set it off. A path that is not
/// UTF-8 is a path, not an empty value.
#[cfg(feature = "tls")]
fn names_nothing(path: &Path) -> bool {
    path.to_str().is_some_and(|text| text.trim().is_empty())
}

/// The roots to trust when nothing named a bundle.
///
/// `None` is the default of `ureq` and of this crate: the Mozilla roots.
#[cfg(feature = "tls")]
fn platform_roots() -> Option<ureq::tls::TlsConfig> {
    #[cfg(feature = "platform-verifier")]
    {
        return Some(
            ureq::tls::TlsConfig::builder()
                .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                .build(),
        );
    }

    #[allow(unreachable_code)]
    None
}

/// Reads a PEM file into the roots to trust, or gives the cause of the error.
///
/// The function does not ignore a bad file. It declines the file and names it.
/// A bad file is a file that it cannot read or a file with no certificates. A
/// file with a `BEGIN CERTIFICATE` block that is not X.509 is also a bad file
/// ([`is_x509`]). A fallback to the compiled-in roots ends in an
/// `UnknownIssuer` that names no file and no variable. The use of only the
/// blocks that parsed has the same result.
///
/// `parse_pem` only divides the file and decodes base64, and `rustls` discards
/// what it cannot parse with no report. Thus a `.p7b` with a certificate label
/// gives an empty root store (refer to
/// [TLS](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#tls)).
#[cfg(feature = "tls")]
fn bundle(path: &Path) -> Result<ureq::tls::TlsConfig, String> {
    use std::io::Read;

    use ureq::tls::{Certificate, PemItem, RootCerts, TlsConfig, parse_pem};

    let shown = path.display();

    // `stat` comes before `open`: `open` on a FIFO blocks until a writer
    // writes, and nothing above this function can stop it with a timeout.
    let found = std::fs::metadata(path)
        .map_err(|e| format!("{CA_BUNDLE} names {shown}, which could not be read: {e}"))?;

    if !found.is_file() {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, which is not a regular file: a root bundle is read whole, \
             and a directory or a pipe has no end to read to"
        ));
    }

    if found.len() > MAX_BUNDLE_BYTES {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, which is {} bytes: a root bundle is a few hundred \
             kilobytes and this reader stops at {MAX_BUNDLE_BYTES}",
            found.len()
        ));
    }

    let mut pem = Vec::new();
    std::fs::File::open(path)
        // The limit again, because the file can grow between the two calls.
        .and_then(|file| file.take(MAX_BUNDLE_BYTES + 1).read_to_end(&mut pem))
        .map_err(|e| format!("{CA_BUNDLE} names {shown}, which could not be read: {e}"))?;

    if pem.len() as u64 > MAX_BUNDLE_BYTES {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, which grew past {MAX_BUNDLE_BYTES} bytes while it was \
             being read"
        ));
    }

    let mut certs: Vec<Certificate<'static>> = Vec::new();
    let mut unparsable = 0usize;
    let mut damaged: Option<String> = None;

    for item in parse_pem(&pem) {
        match item {
            Ok(PemItem::Certificate(cert)) if is_x509(cert.der()) => certs.push(cert),
            Ok(PemItem::Certificate(_)) => unparsable += 1,
            // A private key or an unknown section: not a root. A key and a CA
            // in one file is usual.
            Ok(_) => {}
            // Corrupt base64, or a file cut in the middle of a block. The
            // function counts it and does not ignore it, so that the roots are
            // not less than the file gives. Comments and labels between blocks
            // parse correctly and do not come here.
            Err(why) => {
                damaged.get_or_insert_with(|| why.to_string());
            }
        }
    }

    if let Some(why) = damaged {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, which holds a section that could not be read: {why}. A \
             truncated download or a mangled copy-paste is the usual cause; the roots that did \
             parse are deliberately not used, because a bundle that is quietly shorter than the \
             file names is worse than one that is refused"
        ));
    }

    if unparsable > 0 {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, where {unparsable} of {} -----BEGIN CERTIFICATE----- \
             blocks hold something that is not an X.509 certificate. A PKCS#7 `.p7b` re-armoured \
             under that label is the usual cause; `openssl pkcs7 -print_certs` converts one",
            certs.len() + unparsable
        ));
    }

    if certs.is_empty() {
        return Err(format!(
            "{CA_BUNDLE} names {shown}, which holds no PEM certificates: expected at least one \
             -----BEGIN CERTIFICATE----- block"
        ));
    }

    Ok(TlsConfig::builder()
        .root_certs(RootCerts::new_with_certs(&certs))
        .build())
}

/// DER tags, only those that the skeleton of a certificate uses.
#[cfg(feature = "tls")]
mod der {
    pub(super) const INTEGER: u8 = 0x02;
    pub(super) const BIT_STRING: u8 = 0x03;
    pub(super) const SEQUENCE: u8 = 0x30;
    /// `[0] EXPLICIT`, which contains the version of a certificate. A v1
    /// certificate does not have it.
    pub(super) const VERSION: u8 = 0xa0;
}

/// Returns `true` if these bytes are an X.509 certificate.
///
/// This is not a verification or a full parse. It finds only if `rustls` finds
/// a certificate in the bytes and does not discard them with no report
/// ([`bundle`]).
///
/// ```text
/// Certificate ::= SEQUENCE {
///     tbsCertificate       TBSCertificate,
///     signatureAlgorithm   AlgorithmIdentifier,
///     signatureValue       BIT STRING }
/// ```
///
/// A PKCS#7 `ContentInfo` (a `.p7b`) is also a `SEQUENCE`, but its first member
/// is an OBJECT IDENTIFIER, not the `tbsCertificate` sequence. The function
/// also examines the head of the `tbsCertificate`.
#[cfg(feature = "tls")]
fn is_x509(der: &[u8]) -> bool {
    let Some((body, after)) = expect(der, der::SEQUENCE) else {
        return false;
    };
    if !after.is_empty() {
        return false;
    }

    let Some((tbs, rest)) = expect(body, der::SEQUENCE) else {
        return false;
    };
    let Some((_, rest)) = expect(rest, der::SEQUENCE) else {
        return false;
    };
    let Some((_, rest)) = expect(rest, der::BIT_STRING) else {
        return false;
    };

    rest.is_empty() && is_tbs_certificate(tbs)
}

/// Examines the fixed head of a `TBSCertificate`: an optional version, a serial
/// number, and five `SEQUENCE`s (signature, issuer, validity, subject and the
/// public key). The content after those is optional, changes with the version,
/// and proves nothing more.
#[cfg(feature = "tls")]
fn is_tbs_certificate(tbs: &[u8]) -> bool {
    let after_version = match tlv(tbs) {
        Some((tag, _, rest)) if tag == der::VERSION => rest,
        // A v1 certificate has no version, and the serial number comes first.
        _ => tbs,
    };

    let Some((_, mut rest)) = expect(after_version, der::INTEGER) else {
        return false;
    };

    for _ in 0..5 {
        let Some((_, next)) = expect(rest, der::SEQUENCE) else {
            return false;
        };
        rest = next;
    }

    true
}

/// One DER value with the requested tag: its contents, and the bytes after it.
#[cfg(feature = "tls")]
fn expect(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    match tlv(input) {
        Some((found, contents, rest)) if found == tag => Some((contents, rest)),
        _ => None,
    }
}

/// Divides one DER tag-length-value from the start of `input`.
///
/// The function accepts only what the skeleton of a certificate uses: tags of
/// one byte and definite lengths with the minimum encoding. Indefinite lengths
/// and lengths that are not minimum are BER, not DER.
#[cfg(feature = "tls")]
fn tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;

    // The high-tag-number form, which nothing in the skeleton of a certificate
    // uses.
    if tag & 0x1f == 0x1f {
        return None;
    }

    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7f);
        // 0x80, a count of zero, is the indefinite form. The function accepts
        // a maximum of four length bytes, which is sufficient for a length of
        // `MAX_BUNDLE_BYTES`.
        if count == 0 || count > 4 {
            return None;
        }
        let (bytes, rest) = rest.split_at_checked(count)?;
        // A zero at the start, or a value that fits the short form, is not the
        // DER form of that length.
        if bytes[0] == 0 || (count == 1 && bytes[0] < 0x80) {
            return None;
        }
        let length = bytes
            .iter()
            .fold(0usize, |whole, byte| (whole << 8) | usize::from(*byte));
        (length, rest)
    };

    let (contents, rest) = rest.split_at_checked(length)?;
    Some((tag, contents, rest))
}

/// Declines an `https://` proxy when the crate was built without TLS.
///
/// If not, `ureq` reports a connection error that does not name the missing
/// feature. The `tls` feature is off in worker builds, so that they
/// cross-compile to musl without a C toolchain.
#[cfg(not(feature = "tls"))]
fn tls_unavailable(base: &str) -> Option<ClientError> {
    base.starts_with("https://").then(|| {
        ClientError::Config(format!(
            "{base} needs TLS, and this build has none: the `tls` feature of \
             ytsaurus-client is off. Enable it, or use an http:// proxy."
        ))
    })
}

#[cfg(feature = "tls")]
fn tls_unavailable(_base: &str) -> Option<ClientError> {
    None
}

/// The HTTP verb with which the client sends a command.
///
/// The [HTTP proxy
/// reference](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference)
/// gives the rule:
///
/// > If the command has an input data stream, then PUT. If the command is
/// > mutating, then POST. Otherwise GET.
///
/// The driver registry of the cluster declares the two properties for each
/// command. `write_table` has a data stream and is a PUT. `create` mutates and
/// is a POST. `get` and `get_supported_features` do not mutate and have no data
/// stream, and are GETs. The type is public because
/// [`Client::raw_command`](crate::Client::raw_command) cannot select the verb
/// for a command that it does not know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    /// A command that does not mutate and has no input stream.
    Get,
    /// A command that mutates and has no input stream: most of API v4.
    Post,
    /// A command with an input data stream: `write_table`, `write_file`.
    Put,
}

fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

/// Resolves a `Location` against the address of the request.
///
/// Balancers send relative values (`Location: /api/v4/exists?path=…`), so the
/// function makes the value absolute before the client compares or reports the
/// origin. The forms of [RFC 3986
/// §4.2](https://www.rfc-editor.org/rfc/rfc3986#section-4.2), in sequence, are:
///
/// - An absolute URI stays as it is.
/// - `//host/path` keeps the scheme.
/// - `/path` keeps the scheme and the authority.
/// - A relative path keeps the directory of the request path.
///
/// A reference with no path keeps the path of the base
/// ([§5.3](https://www.rfc-editor.org/rfc/rfc3986#section-5.3)):
/// `?path=//other` against `/api/v4/exists?path=//tmp` is
/// `/api/v4/exists?path=//other`, and `#frag` also keeps the query.
///
/// Returns `None` for an empty `Location` or a request address with no
/// `scheme://`. The client does not act on such a redirect.
fn resolve(request: &str, location: &str) -> Option<String> {
    let location = location.trim();
    if location.is_empty() {
        return None;
    }
    if has_scheme(location) {
        return Some(location.to_owned());
    }

    let (scheme, rest) = request.split_once("://")?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, target) = rest.split_at(end);
    if authority.is_empty() {
        return None;
    }

    if let Some(elsewhere) = location.strip_prefix("//") {
        return Some(format!("{scheme}://{elsewhere}"));
    }
    if location.starts_with('/') {
        return Some(format!("{scheme}://{authority}{location}"));
    }

    // The path and the query of the base. A fragment is not part of the base.
    let base = target.split('#').next().unwrap_or("");
    let path = base.split('?').next().unwrap_or("");

    // A fragment alone keeps the query of the base. A query replaces the query
    // of the base.
    if location.starts_with('#') {
        return Some(format!("{scheme}://{authority}{base}{location}"));
    }
    if location.starts_with('?') {
        return Some(format!("{scheme}://{authority}{path}{location}"));
    }

    // The function merges the location with the directory of the base path, and
    // discards the query of the base.
    let directory = path.rsplit_once('/').map_or("", |(head, _)| head);
    Some(format!("{scheme}://{authority}{directory}/{location}"))
}

/// Returns `true` if a string starts with a URI scheme:
/// `ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ) ":"`. The colon must come before
/// each path, query or fragment. `//host/x` and `/x:y` are not absolute, and
/// `HTTPS://h` is absolute.
fn has_scheme(url: &str) -> bool {
    let Some(colon) = url.find(':') else {
        return false;
    };
    let scheme = &url[..colon];
    !scheme.is_empty()
        && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

/// Returns `true` if two absolute URLs have the same origin: scheme, host and
/// port.
///
/// A redirect that carries credentials uses this result. Userinfo is not part
/// of an origin, so `http://real.example.net@evil.example.net/` is
/// `evil.example.net`. A URL with no port has the default port of the scheme:
/// `https://h` and `https://h:443` are one origin, and `http://h` is a
/// different origin. The function fails closed: a URL that it cannot divide has
/// the same origin as no URL.
fn same_origin(one: &str, other: &str) -> bool {
    match (origin(one), origin(other)) {
        (Some(one), Some(other)) => one == other,
        _ => false,
    }
}

fn origin(url: &str) -> Option<(String, String, u16)> {
    let (scheme, rest) = url.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    let port = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        // A scheme that this client does not use has no default port.
        _ => return None,
    };

    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..end];
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);

    // `[::1]:8080` divides at the last colon. `[::1]` has colons and no port.
    let (host, port) = match host_port.rsplit_once(':') {
        Some((host, given)) if !given.is_empty() && given.bytes().all(|b| b.is_ascii_digit()) => {
            (host, given.parse().ok()?)
        }
        _ => (host_port, port),
    };
    if host.is_empty() {
        return None;
    }

    Some((scheme, host.to_ascii_lowercase(), port))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yson_build::map;

    fn transport(transaction: Option<&str>) -> Transport {
        let mut transport = Transport::new("http://localhost:8000", None, Duration::from_secs(1));
        transport.set_transaction(transaction.map(str::to_owned));
        transport
    }

    fn authenticated() -> Transport {
        Transport::new(
            "http://localhost:8000",
            Some("secret-token".to_owned()),
            Duration::from_secs(1),
        )
    }

    fn rendered(value: &YsonValue) -> String {
        to_string(value, YsonFormat::Text).expect("encodes")
    }

    #[test]
    fn a_bound_client_puts_every_command_in_its_transaction() {
        let params = map([("path", string("//tmp/out"))]);
        let stamped = transport(Some("3-5d231-10001-db88"))
            .in_transaction("write_table", &params)
            .expect("not refused")
            .expect("stamped");

        assert_eq!(
            rendered(&stamped),
            r#"{path="//tmp/out";transaction_id="3-5d231-10001-db88"}"#
        );
    }

    #[test]
    fn an_unbound_client_leaves_the_parameters_alone() {
        // `None` and not a copy: this is the hot path of each command.
        let params = map([("path", string("//tmp/out"))]);
        assert!(
            transport(None)
                .in_transaction("get", &params)
                .expect("not refused")
                .is_none()
        );
    }

    #[test]
    fn a_command_that_names_a_transaction_keeps_the_one_it_named() {
        // `Transaction::commit` sends `commit_transaction` through a client
        // that is bound to that same transaction. If this function overwrites
        // the parameter, the commit continues to operate. But on a *nested*
        // transaction it commits the child, not the parent that the caller
        // named.
        let params = map([("transaction_id", string("the-one-i-meant"))]);
        assert!(
            transport(Some("some-other-one"))
                .in_transaction("commit_transaction", &params)
                .expect("not refused")
                .is_none()
        );
    }

    #[test]
    fn a_scheduler_command_is_not_put_in_a_transaction() {
        // `Transaction` dereferences to `Client`, so
        // `tx.wait_for_operation(&id)` is usual. That call, and the three
        // diagnostic calls that it makes after a failure, go to the scheduler,
        // which has no transaction for them. A `transaction_id` on them
        // operates only while the proxy ignores parameters that it does not
        // know.
        let params = map([("operation_id", string("1-2-3-4"))]);
        let bound = transport(Some("3-5d231-10001-db88"));

        for command in [
            "get_operation",
            "list_jobs",
            "get_job_stderr",
            "abort_operation",
        ] {
            assert!(
                bound
                    .in_transaction(command, &params)
                    .expect("not refused")
                    .is_none(),
                "{command} was stamped with a transaction id"
            );
        }
    }

    #[test]
    fn a_bound_client_refuses_every_sticky_only_command_unless_it_names_a_transaction() {
        let bound = transport(Some("3-5d231-10001-db88"));
        let params = map([("path", string("//tmp/t"))]);

        for &command in STICKY_TRANSACTION_ONLY {
            let refused = bound.in_transaction(command, &params);
            assert!(
                matches!(
                    &refused,
                    Err(ClientError::BoundTransaction { command: c, transaction })
                        if c == command && transaction == "3-5d231-10001-db88"
                ),
                "{command}: {refused:?}"
            );
        }

        // A transaction in the parameters is the selection of the caller: for
        // example a sticky tablet transaction, which the proxy can find.
        let named = map([
            ("path", string("//tmp/t")),
            ("transaction_id", string("the-one-i-meant")),
        ]);
        assert!(
            bound
                .in_transaction("insert_rows", &named)
                .expect("not refused")
                .is_none()
        );

        // Related commands that the proxy does not resolve in the sticky pool
        // get the transaction.
        for command in ["trim_rows", "mount_table", "read_table"] {
            assert!(
                bound
                    .in_transaction(command, &params)
                    .expect("not refused")
                    .is_some(),
                "{command}"
            );
        }
    }

    #[test]
    fn a_raw_sticky_only_command_from_a_bound_client_is_refused_before_connecting() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let client = crate::Client::new(&format!("http://{}", listener.local_addr().unwrap()))
            .with_timeout(Duration::from_secs(1))
            .with_transaction("3-5d231-10001-db88");

        let error = client
            .raw_command(
                Method::Get,
                "explain_query",
                &map([("query", string("* from [//tmp/t]"))]),
                None,
            )
            .expect_err("refused");
        assert!(
            matches!(&error, ClientError::BoundTransaction { command, .. } if command == "explain_query"),
            "{error:?}"
        );
        assert!(!crate::retry::is_retriable(&error), "{error}");

        let accepted = listener.accept().map(|_| ());
        assert!(
            matches!(&accepted, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "a request reached the listener: {accepted:?}"
        );
    }

    /// A real self-signed CA, made for these tests with `openssl req -x509`. An
    /// invented base64 blob also parses, because the PEM reader only divides
    /// sections. But such a fixture proves nothing about the form of the file
    /// that an installation gives.
    #[cfg(feature = "tls")]
    const CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIDHTCCAgWgAwIBAgIUf6mwbBS7JGIyvPDkCpiBRHp914cwDQYJKoZIhvcNAQEL
BQAwHjEcMBoGA1UEAwwTeXRzYXVydXMtcnMgdGVzdCBDQTAeFw0yNjA4MDYyMDM4
MTJaFw00NjA4MDEyMDM4MTJaMB4xHDAaBgNVBAMME3l0c2F1cnVzLXJzIHRlc3Qg
Q0EwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDqPTrcPPGiHlv4aV8v
AdrNtzvlhHciQbd7Pz0tLCmn8OGCjwt3Q/V22h6HSWijIleHPqn6bTSMYfPGAxRe
mAiqSsMLpM+GYWZAg8Kz7VSsK4f0s4dW6i82QYFVk/+04N/0RUJ3A9RTloxSl8+a
HT5MF2x4LGr1eBgpz4UEsC5cJtkzA8OCM2a2TtNiuo/PtKzZx2TuvEk+Ub5Gn/lt
tZn8m9z6o8n51D3vEIfHfXPyFre2+cz+Ao680kc0KP8PWlG89mhvMZ2VYGJG2T/Z
6Ddpj7aXM+jKCCjBTLMkLYaIuNO9//72kmBYsVgaBAMNYMBaBqQX1TOjwxbiBbv5
fbJnAgMBAAGjUzBRMB0GA1UdDgQWBBSniLAZD6er7hHpwg12hIX57PHb2TAfBgNV
HSMEGDAWgBSniLAZD6er7hHpwg12hIX57PHb2TAPBgNVHRMBAf8EBTADAQH/MA0G
CSqGSIb3DQEBCwUAA4IBAQBsR5VKflwEwRTNY1dobAWKS6kLTszpRFlQN2qBMTv+
NhS0i7mrNUzKadZkmlQuOMIhZl6gR4mB0XVPgkJKJ+ch8SfuaBW3Po4dTdrKfB6K
CgCTM54UB3QQAlAjpVhLCS7aCT8hgKEX1+1OD1SmBNQ/Jj9OOoKxVkq9prjSzILW
pXeT/OKKRqZ7tjG2jh55XPgE+GWLCfo3VsPqcleAoxQEWATryTF4fwKI9tuAgJ8p
pN1M6UxJFatwx23InC/jVPR6wBu5h1SyCjIxuW/j8pgriTm8wR3XaTly49j6VQDH
8KGhyM+0UsZEWeI05Uq9c/Vs5TlJAcnvwJwxJqREhlHY
-----END CERTIFICATE-----
";

    /// The key part of a pair. A file with only this key is the error that the
    /// refusal of an empty parse is for. The file is PEM and a correctly formed
    /// section, and it contains no root to trust.
    #[cfg(feature = "tls")]
    const KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgt4eMMaSBwIKAgwrT
zzKo64LyF0YMvm3I61+EK3DDRDmhRANCAAS3XrEb3d5QdjQGGuAny4phX9xstUpp
B7b7J0xB2R7nPBn3+4PRz/35FJrHFmNkKD47D6ZMldYk7ykxNLNBGzIU
-----END PRIVATE KEY-----
";

    /// The same self-signed CA as [`CA_PEM`], changed into a PKCS#7 `.p7b` with
    /// `openssl crl2pkcs7 -nocrl -certfile ca.pem -outform DER` and then
    /// armored in base64 with a `CERTIFICATE` label. A Windows export that a
    /// person converts manually has this form.
    ///
    /// The constant is authentic: it decodes, it is correctly formed DER, and
    /// it is a `ContentInfo`, not a `Certificate`. `parse_pem` accepts it,
    /// `rustls` discards it with no report, and the root store is then empty.
    /// This one constant shows the full defect.
    #[cfg(feature = "tls")]
    const REARMOURED_P7B: &str = "\
-----BEGIN CERTIFICATE-----
MIIDTAYJKoZIhvcNAQcCoIIDPTCCAzkCAQExADALBgkqhkiG9w0BBwGgggMhMIID
HTCCAgWgAwIBAgIUf6mwbBS7JGIyvPDkCpiBRHp914cwDQYJKoZIhvcNAQELBQAw
HjEcMBoGA1UEAwwTeXRzYXVydXMtcnMgdGVzdCBDQTAeFw0yNjA4MDYyMDM4MTJa
Fw00NjA4MDEyMDM4MTJaMB4xHDAaBgNVBAMME3l0c2F1cnVzLXJzIHRlc3QgQ0Ew
ggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDqPTrcPPGiHlv4aV8vAdrN
tzvlhHciQbd7Pz0tLCmn8OGCjwt3Q/V22h6HSWijIleHPqn6bTSMYfPGAxRemAiq
SsMLpM+GYWZAg8Kz7VSsK4f0s4dW6i82QYFVk/+04N/0RUJ3A9RTloxSl8+aHT5M
F2x4LGr1eBgpz4UEsC5cJtkzA8OCM2a2TtNiuo/PtKzZx2TuvEk+Ub5Gn/lttZn8
m9z6o8n51D3vEIfHfXPyFre2+cz+Ao680kc0KP8PWlG89mhvMZ2VYGJG2T/Z6Ddp
j7aXM+jKCCjBTLMkLYaIuNO9//72kmBYsVgaBAMNYMBaBqQX1TOjwxbiBbv5fbJn
AgMBAAGjUzBRMB0GA1UdDgQWBBSniLAZD6er7hHpwg12hIX57PHb2TAfBgNVHSME
GDAWgBSniLAZD6er7hHpwg12hIX57PHb2TAPBgNVHRMBAf8EBTADAQH/MA0GCSqG
SIb3DQEBCwUAA4IBAQBsR5VKflwEwRTNY1dobAWKS6kLTszpRFlQN2qBMTv+NhS0
i7mrNUzKadZkmlQuOMIhZl6gR4mB0XVPgkJKJ+ch8SfuaBW3Po4dTdrKfB6KCgCT
M54UB3QQAlAjpVhLCS7aCT8hgKEX1+1OD1SmBNQ/Jj9OOoKxVkq9prjSzILWpXeT
/OKKRqZ7tjG2jh55XPgE+GWLCfo3VsPqcleAoxQEWATryTF4fwKI9tuAgJ8ppN1M
6UxJFatwx23InC/jVPR6wBu5h1SyCjIxuW/j8pgriTm8wR3XaTly49j6VQDH8KGh
yM+0UsZEWeI05Uq9c/Vs5TlJAcnvwJwxJqREhlHYMQA=
-----END CERTIFICATE-----
";

    /// A file in the temporary directory, removed when the test is done.
    ///
    /// `YT_CA_BUNDLE` names a path, so the code that the test examines reads a
    /// path, and there is nothing to inject. The name has a
    /// [`unique::word`](crate::unique::word) because the test binary runs its
    /// tests in threads. If two of these write one path, each of the two tests
    /// reads the bundle of the other.
    #[cfg(feature = "tls")]
    struct TempPem(std::path::PathBuf);

    #[cfg(feature = "tls")]
    impl TempPem {
        fn new(contents: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("ytsaurus-rs-ca-{:x}.pem", crate::unique::word(0)));
            std::fs::write(&path, contents).expect("writes the bundle");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }

        /// The path as the refusals write it, to assert that they name it.
        fn shown(&self) -> String {
            self.0.display().to_string()
        }
    }

    #[cfg(feature = "tls")]
    impl Drop for TempPem {
        fn drop(&mut self) {
            std::fs::remove_file(&self.0).ok();
        }
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_becomes_the_roots_and_its_private_key_is_left_alone() {
        // Two certificates and a key in one file: the form of
        // `/etc/ssl/certs/ca-certificates.crt` together with a deployment that
        // keeps all items in one PEM. Only the certificates are roots.
        let file = TempPem::new(&format!("{CA_PEM}{KEY_PEM}{CA_PEM}"));
        let config = bundle(file.path()).expect("a bundle with certificates in it");

        match config.root_certs() {
            ureq::tls::RootCerts::Specific(certs) => assert_eq!(certs.len(), 2),
            other => panic!("the bundle did not become the roots: {other:?}"),
        }
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_that_parses_to_nothing_is_refused() {
        // A silent use of the Mozilla roots is not correct. It answers a
        // deliberate request with `UnknownIssuer`, which names no file and no
        // cause. The variable is there to stop that error.
        for (what, contents) in [
            ("a key and no certificate", KEY_PEM),
            ("an empty file", ""),
            ("the cluster's HTML login page", "<html>Sign in</html>\n"),
        ] {
            let file = TempPem::new(contents);
            let refusal = bundle(file.path()).expect_err(what);

            assert!(refusal.contains(CA_BUNDLE), "{what}: {refusal}");
            assert!(refusal.contains(&file.shown()), "{what}: {refusal}");
            assert!(refusal.contains("no PEM certificates"), "{what}: {refusal}");
        }
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_pkcs7_bundle_wearing_a_certificate_label_is_refused() {
        // The primary defect. PEM is an envelope: `parse_pem` divides and
        // decodes base64 and examines nothing, and `rustls` then discards what
        // it cannot parse *with no report*. Without the check, the client
        // accepts this file and the root store is empty. Each request then
        // gives an `UnknownIssuer` that names no file and no variable.
        // `YT_CA_BUNDLE` is there to stop that result, and here the result
        // comes through `YT_CA_BUNDLE`.
        let file = TempPem::new(REARMOURED_P7B);
        let refusal = bundle(file.path()).expect_err("a PKCS#7 blob is not a certificate");

        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains(&file.shown()), "{refusal}");
        assert!(refusal.contains("not an X.509 certificate"), "{refusal}");
        assert!(refusal.contains("PKCS#7"), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn one_good_certificate_does_not_excuse_the_rest_of_the_file() {
        // The truncation case: a real root together with two blocks that are
        // not certificates. If the client accepts the file, it trusts one third
        // of what the caller wrote and gives no report. The request that then
        // fails blames the cluster.
        let file = TempPem::new(&format!("{CA_PEM}{REARMOURED_P7B}{REARMOURED_P7B}"));
        let refusal = bundle(file.path()).expect_err("two blocks are not certificates");

        assert!(refusal.contains("2 of 3"), "{refusal}");
        assert!(refusal.contains(&file.shown()), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_block_that_did_not_survive_the_envelope_refuses_the_file_too() {
        // The other part of the same truncation: a section that does not
        // decode. `parse_pem` gives `Err` for it, and the roots that parsed are
        // good. That is the trap. A store that is shorter than the file, with
        // no report, fails subsequently as `UnknownIssuer` against a cluster
        // that is not the cause.
        //
        // Usual bundles do not come here: a comment at the start or a label
        // between blocks parses with no error. Only damage comes here.
        for (what, body) in [
            (
                "corrupt base64",
                format!(
                    "{CA_PEM}-----BEGIN CERTIFICATE-----\n!!!! not base64 !!!!\n\
                     -----END CERTIFICATE-----\n{CA_PEM}"
                ),
            ),
            (
                "a file that stops mid-block",
                format!("{CA_PEM}-----BEGIN CERTIFICATE-----\nMIIB"),
            ),
        ] {
            let file = TempPem::new(&body);
            let refusal = bundle(file.path()).err().unwrap_or_else(|| {
                panic!("{what} should refuse the file rather than shorten the store")
            });

            assert!(refusal.contains(&file.shown()), "{what}: {refusal}");
            assert!(refusal.contains("could not be read"), "{what}: {refusal}");
        }
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_larger_than_any_bundle_is_refused_rather_than_held() {
        // The test sets the size and does not write the bytes. The code reads
        // the size from the metadata of the file, so it does not read the
        // bytes. The limit is there for that. Without the limit, a 512 MB file
        // used 18.7 s and 1.27 GB of resident memory, and then did not parse.
        let file = TempPem::new("");
        std::fs::OpenOptions::new()
            .write(true)
            .open(file.path())
            .and_then(|f| f.set_len(MAX_BUNDLE_BYTES + 1))
            .expect("sizes the file");

        let refusal = bundle(file.path()).expect_err("larger than any root bundle");

        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains(&file.shown()), "{refusal}");
        assert!(refusal.contains("a few hundred kilobytes"), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_that_is_not_a_regular_file_is_refused_rather_than_read() {
        // A directory, and by the same check a FIFO, which is the important
        // one. An open of a named pipe for a read blocks until a writer writes
        // to it. `Client::new` cannot return an error, and the global timeout
        // of the client applies to requests and not to files. Nothing above
        // this check stops the wait.
        let refusal = bundle(&std::env::temp_dir()).expect_err("a directory is not a bundle");

        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains("not a regular file"), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_beats_whatever_the_build_would_have_trusted() {
        // The precedence. It is also the cause for which the feature is not
        // only "trust the OS". A bundle is the more accurate answer, and the
        // caller gave it deliberately. With `platform-verifier` off, this shows
        // that the client uses the bundle and not the Mozilla roots. With
        // `platform-verifier` on, the client also uses the bundle and not the
        // platform verifier, which is the important case to pin.
        let file = TempPem::new(CA_PEM);
        let chosen = roots_for(Some(file.path()))
            .expect("a readable bundle")
            .expect("some roots");

        assert!(
            matches!(chosen.root_certs(), ureq::tls::RootCerts::Specific(_)),
            "{:?}",
            chosen.root_certs()
        );
    }

    /// `heavy_base` with the default rules: a name cannot go out of the domain.
    fn routed(configured: &str, host: &str) -> Option<String> {
        heavy_base(configured, host, &HeavyHosts::SameDomain).ok()
    }

    /// `heavy_base` without the domain rule.
    fn routed_anywhere(configured: &str, host: &str) -> Option<String> {
        heavy_base(configured, host, &HeavyHosts::Anywhere).ok()
    }

    #[test]
    fn a_host_from_the_cluster_keeps_the_scheme_it_was_reached_by() {
        // `/hosts` answers names, not URLs. A cluster that the client connects
        // to through TLS serves heavy commands through TLS. A cluster that the
        // client connects to through HTTP without TLS (a local installation, a
        // tunnel) does not accept the handshake.
        assert_eq!(
            routed("https://cluster.example.net", "n0132-sas.example.net"),
            Some("https://n0132-sas.example.net".to_owned())
        );
        assert_eq!(
            routed("http://cluster.example.net", "n0132-sas.example.net"),
            Some("http://n0132-sas.example.net".to_owned())
        );
        // A name with a port keeps its port.
        assert_eq!(
            routed(
                "http://cluster.example.net:8000",
                "n0132-sas.example.net:9013"
            ),
            Some("http://n0132-sas.example.net:9013".to_owned())
        );
        // A name with no port gets the configured port, which is the usual
        // case. The coordinator lists host names with no port unless its
        // `ShowPorts` configuration changes that. For a cluster at :8000, there
        // is no cause to think that its heavy proxies answer on 80.
        assert_eq!(
            routed("http://cluster.example.net:8000", "n0132-sas.example.net"),
            Some("http://n0132-sas.example.net:8000".to_owned())
        );
        assert_eq!(
            routed("https://cluster.example.net:8443", "n0132-sas.example.net"),
            Some("https://n0132-sas.example.net:8443".to_owned())
        );
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_named_bundle_that_will_not_parse_refuses_the_choice_itself() {
        // `roots_for` is where the fallback can hide. If
        // `bundle(path).map(Some)` becomes `Ok(bundle(path).ok())`, a bundle
        // that the client cannot read means "nothing was named". The result is
        // the Mozilla roots and the `UnknownIssuer` with no report again. The
        // patch that the issue proposed did this, word for word.
        let file = TempPem::new(KEY_PEM);
        let refusal = roots_for(Some(file.path())).expect_err("a key is not a root");

        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains(&file.shown()), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_variable_that_names_nothing_is_not_a_bundle() {
        // `export YT_CA_BUNDLE=` is how a shell profile sets a bundle off. If
        // the client reads it as a path, each request gives a refusal.
        for named in [None, Some(Path::new("")), Some(Path::new("   "))] {
            let chosen = roots_for(named).expect("no bundle was named");
            let roots = chosen.as_ref().map(ureq::tls::TlsConfig::root_certs);

            // With `platform-verifier` on, an unset variable asks for the trust
            // store of the operating system.
            #[cfg(feature = "platform-verifier")]
            assert!(
                matches!(roots, Some(ureq::tls::RootCerts::PlatformVerifier)),
                "{roots:?}"
            );

            // Without it, nothing is configured and `ureq` keeps the Mozilla
            // bundle that it compiles in.
            #[cfg(not(feature = "platform-verifier"))]
            assert!(roots.is_none(), "{roots:?}");
        }
    }

    #[test]
    fn a_hosts_answer_cannot_send_the_token_somewhere_else() {
        // The `/hosts` body decides where each heavy command goes, and a heavy
        // command carries the OAuth token of the caller. Thus, on a base with
        // HTTP and no TLS, a forged body is as easy as a forged `Location`
        // header. This client does not accept such a redirect.

        // 1. The scheme downgrade. `http://n0132` from an `https://` client
        //    removes TLS and puts the token on the wire in cleartext.
        assert_eq!(routed("https://cluster.example.net", "http://n0132"), None);
        assert_eq!(
            routed("https://cluster.example.net", "https://n0132.example.net"),
            None,
            "a name that spells its own scheme is not a name"
        );

        // 2. The userinfo trick. `real@evil` is a URL with the *host* `evil`.
        //    Each parser discards the part that looks safe.
        assert_eq!(
            routed(
                "https://cluster.example.net",
                "real.example.net@evil.example.net"
            ),
            None
        );

        // 3. A path, a query or a fragment. Not one of them belongs in a host
        //    name, and each can make one name read as a different name.
        for shape in [
            "n0132.example.net/../../evil",
            "n0132.example.net/api",
            "n0132.example.net?x=1",
            "n0132.example.net#f",
            "n0132 .example.net",
            "n0132.example.net\tn0133.example.net",
            "",
            "   ",
        ] {
            assert_eq!(
                routed("https://cluster.example.net", shape),
                None,
                "{shape:?} was accepted as a host name"
            );
        }

        // The client normalizes padding around the name and does not decline
        // the name. For that cause the empty entries above are empty.
        assert_eq!(
            routed("https://cluster.example.net", " \tn0132.example.net\n"),
            Some("https://n0132.example.net".to_owned())
        );

        // 4. A fully different location. The name must be in the domain of the
        //    address that the caller selected.
        for elsewhere in [
            "n0132-sas.somewhere-else.net",
            "cluster.example.net.evil.com",
            "evil.com",
            "notexample.net",
        ] {
            assert_eq!(
                routed("https://cluster.example.net", elsewhere),
                None,
                "{elsewhere} was followed"
            );
        }
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_that_cannot_be_read_is_refused_rather_than_ignored() {
        let missing = std::env::temp_dir().join("ytsaurus-rs-no-such-bundle.pem");
        let refusal = bundle(&missing).expect_err("nothing to read");

        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains("could not be read"), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn the_variable_is_spelled_the_way_the_documentation_spells_it() {
        // The one assertion that is about the name and not about what the name
        // does. All other tests compare against the constant. Thus a change of
        // its *value* keeps the tests green while the crate reads a variable
        // that nobody sets. The README, the crate documentation, the CHANGELOG
        // and the `yt` CLI all write `YT_CA_BUNDLE`.
        assert_eq!(CA_BUNDLE, "YT_CA_BUNDLE");

        let missing = std::env::temp_dir().join("ytsaurus-rs-no-such-bundle.pem");
        let refusal = bundle(&missing).expect_err("nothing to read");
        assert!(refusal.contains("YT_CA_BUNDLE"), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_named_bundle_reaches_the_agent_that_is_built_from_it() {
        // The other part of the chain: a correct selection in `roots_for` has
        // no value if `build_agent` discards the answer. Nothing else reads
        // back the configuration of the agent.
        let file = TempPem::new(CA_PEM);
        let (agent, refused) = build_agent(Duration::from_secs(1), Some(file.path()));

        assert!(refused.is_none(), "{refused:?}");
        assert!(
            matches!(
                agent.config().tls_config().root_certs(),
                ureq::tls::RootCerts::Specific(_)
            ),
            "{:?}",
            agent.config().tls_config().root_certs()
        );
    }

    #[test]
    fn the_domain_a_discovered_host_has_to_share() {
        // The configured host itself, and each name in its parent domain.
        assert!(same_domain("cluster.example.net", "cluster.example.net"));
        assert!(same_domain("cluster.example.net", "n0132-sas.example.net"));
        assert!(same_domain(
            "cluster.example.net",
            "n0132-sas.cluster.example.net"
        ));
        assert!(same_domain("cluster.example.net", "example.net"));
        // Case is not part of a host name.
        assert!(same_domain("Cluster.Example.NET", "n0132-sas.example.net"));

        // Never less than two labels. If not, a client configured with
        // `example.net` accepts each name in `.net`.
        assert!(!same_domain("example.net", "n0132-sas.other.net"));
        assert!(same_domain("example.net", "n0132-sas.example.net"));

        // A literal address has no domain to share, so it admits only itself.
        assert!(same_domain("10.0.0.7", "10.0.0.7"));
        assert!(!same_domain("10.0.0.7", "10.0.0.8"));
        assert!(!same_domain("10.0.0.7", "n0132-sas.example.net"));
        assert!(!same_domain("cluster.example.net", "10.0.0.7"));

        // Suffix, not substring: this rule is there to prevent that trap.
        assert!(!same_domain("cluster.example.net", "evil-example.net"));
        assert!(!same_domain("cluster.example.net", "example.net.evil.com"));
    }

    #[test]
    fn a_bare_cluster_name_is_matched_as_a_label_and_not_as_a_domain() {
        // `YT_PROXY=hume`, a cluster name with no dots, is the usual form, and
        // `Transport::new` accepts it deliberately. It has no leftmost label to
        // remove. With only the parent-domain rule, the domain is "the name
        // itself", and the client declines the real answer of a real
        // installation: `["n0008-sas.hume.yt.example.net"]` in full. The state
        // is then "this cluster has no heavy proxies" until the subsequent
        // refresh interval. The operator gets the refusal of a control proxy
        // and nothing to connect it to.
        assert!(same_domain("hume", "n0008-sas.hume.yt.example.net"));
        // The form of the example in the documentation, which is the same rule.
        assert!(same_domain("cluster-name", "n0008-sas.cluster-name"));
        // And Kubernetes, where a service that the client addresses by its
        // short name answers with the fully qualified name.
        assert!(same_domain(
            "yt-http-proxy",
            "yt-http-proxy-0.yt-http-proxy.yt.svc.cluster.local"
        ));

        // Not the leftmost label, which is the position of the name of the
        // *proxy*. A name with the cluster name in that position claims to be
        // the cluster, in the zone of a different owner.
        assert!(!same_domain("hume", "hume.evil.com"));
        // A full label, not a prefix of one.
        assert!(!same_domain("hume", "n0008-sas.humeier.yt.example.net"));
        assert!(!same_domain("hume", "evil.com"));
        // The rule also admits the configured name itself.
        assert!(same_domain("hume", "hume"));

        // And through `heavy_base`, where the base URL that `Transport::new`
        // builds for a name with no dot meets the rule. `Client::new("hume")`
        // is `https://hume`, and the answer above is what a real installation
        // returns for it.
        assert_eq!(
            routed("https://hume", "n0008-sas.hume.yt.example.net"),
            Some("https://n0008-sas.hume.yt.example.net".to_owned())
        );
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_bundle_the_agent_could_not_honour_is_carried_out_of_the_constructor() {
        // `build_agent` has no `Result` for an error, so it must return a
        // refusal. If it discards the refusal (`Err(_) => {}`), the client
        // looks built, trusts the Mozilla roots, and does not name the file
        // that the caller gave.
        let file = TempPem::new(KEY_PEM);
        let (_, refused) = build_agent(Duration::from_secs(1), Some(file.path()));

        let refusal = refused.expect("the refusal reaches the transport");
        assert!(refusal.contains(CA_BUNDLE), "{refusal}");
        assert!(refusal.contains(&file.shown()), "{refusal}");
    }

    #[test]
    #[cfg(feature = "tls")]
    fn the_der_check_takes_certificates_and_leaves_everything_else() {
        use ureq::tls::{Certificate, PemItem, parse_pem};

        let der = |pem: &str| {
            parse_pem(pem.as_bytes())
                .find_map(|item| match item {
                    Ok(PemItem::Certificate(cert)) => Some(Certificate::to_owned(&cert)),
                    _ => None,
                })
                .expect("one CERTIFICATE block")
        };

        assert!(is_x509(der(CA_PEM).der()));
        assert!(!is_x509(der(REARMOURED_P7B).der()));

        // An empty input, a truncated certificate, and a certificate with one
        // more byte at the end. These are the three types of incorrect length.
        let good = der(CA_PEM);
        assert!(!is_x509(&[]));
        assert!(!is_x509(&good.der()[..good.der().len() - 1]));
        assert!(!is_x509(&[good.der(), b"\x00"].concat()));
    }

    #[test]
    #[cfg(feature = "tls")]
    fn a_refused_bundle_is_reported_instead_of_the_first_request() {
        // The client finds the refusal while it builds the agent, where no
        // operation can return an error. The refusal waits here for one that
        // can.
        let mut transport =
            Transport::new("https://cluster.example.net", None, Duration::from_secs(1));
        transport.tls_refused = Some("YT_CA_BUNDLE names /etc/no-such-file".to_owned());

        let error = transport.unusable(&transport.base).expect("a refusal");
        assert!(matches!(error, ClientError::Config(_)), "{error}");
        // And against the address that the client connects to for a heavy
        // command. The same bundle declines a discovered https:// heavy proxy,
        // and does not decline one with HTTP and no TLS.
        assert!(
            transport
                .unusable("https://n0132-sas.example.net")
                .is_some()
        );
        assert!(transport.unusable("http://n0132-sas.example.net").is_none());
        assert!(error.to_string().contains("YT_CA_BUNDLE"), "{error}");
    }

    #[test]
    fn a_refused_bundle_does_not_stop_a_cluster_reached_over_plain_http() {
        // There is no handshake, so the bundle configures nothing. A variable
        // in a shell profile that is out of date is not a cause to decline a
        // local cluster.
        let mut transport = transport(None);
        transport.tls_refused = Some("YT_CA_BUNDLE names /etc/no-such-file".to_owned());

        assert!(transport.unusable(&transport.base).is_none());
    }

    /// A transport that must decline each request before it opens a socket, in
    /// **each of the two** feature configurations.
    ///
    /// With `tls` on, the cause is a `YT_CA_BUNDLE` that the client cannot
    /// apply. With `tls` off, the cause is an `https://` proxy in a build that
    /// has no handshake. The two are [`Transport::unusable`], which the two
    /// tests below pin. The base is a closed port on the loopback. Thus a
    /// `Transport` that *does* get to the network fails fast and clearly, and
    /// does not resolve a name that is possibly there.
    fn cannot_send() -> Transport {
        let mut transport = Transport::new("https://127.0.0.1:1", None, Duration::from_millis(250));
        transport.set_retries(RetryPolicy::none().quiet());
        #[cfg(feature = "tls")]
        {
            transport.tls_refused = Some(format!("{CA_BUNDLE} names /etc/no-such-file"));
        }
        transport
    }

    #[test]
    fn a_command_is_refused_before_a_socket_is_opened() {
        // `dispatch` is the point through which each command goes: `send`,
        // `open` and `upload` all call it. Its guard decides if an unusable
        // transport gives its cause, or fails at the handshake with a sentence
        // about the network. Without this test, the other tests stay green when
        // an edit removes the guard.
        let transport = cannot_send();
        let error = transport
            .dispatch(
                &transport.base,
                Method::Get,
                "get_supported_features",
                &map::<&str>([]),
                Outgoing::Empty,
                false,
            )
            .expect_err("a transport that cannot be used");

        assert!(matches!(error, ClientError::Config(_)), "{error}");
    }

    #[test]
    fn the_hosts_lookup_is_refused_before_a_socket_is_opened() {
        // `/hosts` is not a command, and `fetch` builds its request manually.
        // For that cause the request carried no token at one time. The guard is
        // one of the four items that `fetch` makes sure the request has.
        let error = cannot_send()
            .fetch("/hosts", "hosts")
            .expect_err("a transport that cannot be used");

        assert!(matches!(error, ClientError::Config(_)), "{error}");
    }

    #[test]
    fn an_installation_that_really_does_answer_elsewhere_can_say_so() {
        // The opt-in, for a cluster behind a vanity address, or one with heavy
        // proxies in a different zone. It removes the domain rule and nothing
        // else. The scheme continues to come from the configured address, and a
        // name with other URL parts is not a name.
        assert_eq!(
            routed_anywhere(
                "https://cluster.example.net",
                "n0132-sas.somewhere-else.net"
            ),
            Some("https://n0132-sas.somewhere-else.net".to_owned())
        );
        assert_eq!(
            routed_anywhere("https://cluster.example.net", "http://n0132"),
            None,
            "the escape hatch is about the domain, not about the scheme"
        );
        assert_eq!(
            routed_anywhere(
                "https://cluster.example.net",
                "real.example.net@evil.example.net"
            ),
            None
        );
        // And not about empty entries. Without the domain rule, this check is
        // the only item between an empty name and the base URL `https://:8000`.
        for blank in ["", "   ", "\t\n"] {
            assert_eq!(
                routed_anywhere("https://cluster.example.net:8000", blank),
                None,
                "{blank:?} was accepted as a host name"
            );
        }
    }

    #[test]
    fn a_list_written_out_by_hand_is_the_third_answer() {
        // The domain rule is a guard against an incorrectly typed name, not a
        // boundary: on a shared platform, each other tenant shares the parent
        // domain. A list that a person wrote deliberately is the boundary. It
        // is also the only correction for a domain rule that is incorrect by
        // one label, other than to remove the rule fully.
        let only = HeavyHosts::Only(vec![
            "n0132-sas.somewhere-else.net".to_owned(),
            "n0133-sas.somewhere-else.net:9013".to_owned(),
        ]);

        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "n0132-sas.somewhere-else.net",
                &only
            ),
            Ok("https://n0132-sas.somewhere-else.net:8443".to_owned()),
            "a listed name outside the domain is still allowed"
        );
        // Case is not part of a host name, and the comparison includes a port
        // only where the two sides name one. `/hosts` usually names none.
        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "N0133-SAS.somewhere-else.net:9013",
                &only
            ),
            Ok("https://N0133-SAS.somewhere-else.net:9013".to_owned()),
        );
        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "n0133-sas.somewhere-else.net",
                &only
            ),
            Ok("https://n0133-sas.somewhere-else.net:8443".to_owned()),
            "a listed port must not be a requirement on an answer that has none"
        );
        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "n0133-sas.somewhere-else.net:9014",
                &only
            ),
            Err(Declined::Elsewhere),
            "a port both sides name has to be the same port"
        );
        // The client declines each other name, also a name that the domain rule
        // permits: the list makes the set smaller and not larger.
        assert_eq!(
            heavy_base(
                "https://cluster.example.net",
                "n0134-sas.example.net",
                &only
            ),
            Err(Declined::Elsewhere)
        );
        assert_eq!(
            heavy_base("https://cluster.example.net", "http://n0132", &only),
            Err(Declined::Malformed),
            "a list is about which names, not about what a name may look like"
        );
        // An empty list admits nothing, which is a method to set routing off.
        assert_eq!(
            heavy_base(
                "https://cluster.example.net",
                "n0132-sas.example.net",
                &HeavyHosts::Only(Vec::new())
            ),
            Err(Declined::Elsewhere)
        );
    }

    #[test]
    fn a_named_domain_widens_the_rule_without_removing_it() {
        // The form of a large installation: the address of the cluster is
        // `cluster.example.net` and `/hosts` answers seventy-nine names in
        // `proxy-zone.net`. The two other settings are to write all
        // seventy-nine names, which are out of date when one name rotates, and
        // to remove the rule.
        let under = HeavyHosts::Under {
            domains: vec!["proxy-zone.net".to_owned()],
            ignored: Vec::new(),
        };
        let configured = "https://cluster.example.net";

        assert_eq!(
            heavy_base(configured, "n0132-sas.rack7.proxy-zone.net", &under),
            Ok("https://n0132-sas.rack7.proxy-zone.net".to_owned())
        );
        // Case is not part of a host name here also.
        assert_eq!(
            heavy_base(configured, "N0133-SAS.rack7.PROXY-ZONE.net", &under),
            Ok("https://N0133-SAS.rack7.PROXY-ZONE.net".to_owned())
        );
        // The domain itself, not only the names in it.
        assert_eq!(
            heavy_base(configured, "proxy-zone.net", &under),
            Ok("https://proxy-zone.net".to_owned())
        );
        // It adds to the rule and does not replace it: the domain of the
        // configured address continues to admit its own proxies.
        assert_eq!(
            heavy_base(configured, "n0008-sas.example.net", &under),
            Ok("https://n0008-sas.example.net".to_owned())
        );
        // And it stays a rule. A name that only looks like the domain is not in
        // it, and the result for each other name does not change.
        for elsewhere in [
            "proxy-zone.net.evil.com",
            "evil-proxy-zone.net",
            "n0132-sas.somewhere-else.net",
        ] {
            assert_eq!(
                heavy_base(configured, elsewhere, &under),
                Err(Declined::Elsewhere),
                "{elsewhere}"
            );
        }
        // The client declines a name that is not a name before all of this. A
        // named domain gives which hosts, not the permitted form of a host.
        assert_eq!(
            heavy_base(configured, "http://n0132-sas.rack7.proxy-zone.net", &under),
            Err(Declined::Malformed)
        );
        // An empty list is the same as the default, so a variable with an empty
        // value cannot make the rule larger with no report.
        assert_eq!(
            heavy_base(
                configured,
                "n0132-sas.rack7.proxy-zone.net",
                &HeavyHosts::Under {
                    domains: Vec::new(),
                    ignored: Vec::new(),
                }
            ),
            Err(Declined::Elsewhere)
        );
    }

    #[test]
    fn a_refusal_names_the_domains_that_were_added() {
        // The refusal is all the information that an operator has. A refusal
        // that names only the configured address reads as if the client ignored
        // the list.
        let under = HeavyHosts::Under {
            domains: vec!["proxy-zone.net".to_owned()],
            ignored: Vec::new(),
        };
        let because = Declined::Elsewhere.because(&under, "https://cluster.example.net");

        assert!(because.contains("cluster.example.net"), "{because}");
        assert!(because.contains("proxy-zone.net"), "{because}");

        // With nothing added there is nothing more to name, and the sentence is
        // the sentence of the default rule.
        assert_eq!(
            Declined::Elsewhere.because(
                &HeavyHosts::Under {
                    domains: Vec::new(),
                    ignored: Vec::new(),
                },
                "https://cluster.example.net"
            ),
            Declined::Elsewhere.because(&HeavyHosts::SameDomain, "https://cluster.example.net")
        );
    }

    #[test]
    fn a_written_domain_is_normalised_the_way_it_gets_written() {
        // These values arrive from `YT_HEAVY_PROXY_DOMAINS` and from
        // configuration files as frequently as from a literal. Thus each form
        // that a person writes for one domain must give the same rule. The
        // wildcard is the most important: `*.proxy-zone.net` is how prose and a
        // certificate give a zone. Kept verbatim, it tests
        // `ends_with(".*.proxy-zone.net")` and finds no host. The feature then
        // does nothing with no report, and the heavy commands continue to fail.
        //
        // And they are one domain, not six. A refusal with the text `not under
        // cluster.example.net or under proxy-zone.net, proxy-zone.net,
        // proxy-zone.net` looks like a defect in the client to the one person
        // who reads it.
        let mut transport = Transport::new("https://cluster.example.net", None, HOSTS_TIMEOUT);
        transport.set_heavy_proxies_under(vec![
            "  .Proxy-Zone.net. ".to_owned(),
            "*.proxy-zone.net".to_owned(),
            "https://proxy-zone.net".to_owned(),
            "proxy-zone.net:443".to_owned(),
            "https://proxy-zone.net./".to_owned(),
            "proxy-zone.net.:443".to_owned(),
        ]);

        assert_eq!(
            transport.heavy_hosts_debug(),
            r#"Under { domains: ["proxy-zone.net"], ignored: [] }"#
        );
        assert_eq!(
            heavy_base(
                &transport.base,
                "n0132-sas.rack7.proxy-zone.net",
                &transport.hosts
            ),
            Ok("https://n0132-sas.rack7.proxy-zone.net".to_owned()),
        );
    }

    #[test]
    fn an_entry_that_is_not_a_domain_is_dropped_rather_than_believed() {
        // An entry of one label is the dangerous one. `net` is possibly an
        // incorrectly typed real domain. As a suffix, it admits each `.net`
        // host that `/hosts` can name, which is `with_heavy_proxies_anywhere`
        // by accident. The client keeps it in `ignored` and does not discard
        // it. A setting that changes nothing and reports nothing looks the same
        // as a setting that this client did not read. An empty entry is a comma
        // at the end, and a report is not necessary.
        let mut transport = Transport::new("https://cluster.example.net", None, HOSTS_TIMEOUT);
        transport.set_heavy_proxies_under(vec![
            "net".to_owned(),
            "   ".to_owned(),
            String::new(),
            ".".to_owned(),
            "*".to_owned(),
        ]);

        assert_eq!(
            transport.heavy_hosts_debug(),
            r#"Under { domains: [], ignored: ["net"] }"#
        );
        // And it is in the refusal, which is the only place where an operator
        // looks.
        let because = Declined::Elsewhere.because(&transport.hosts, &transport.base);
        assert!(because.contains("ignored, not a domain: net"), "{because}");
        // And with all entries removed, the rule is the same as the default.
        // The domain of the configured address admits its own proxies, and
        // admits nothing else.
        assert_eq!(
            heavy_base(&transport.base, "n0132-sas.example.net", &transport.hosts),
            Ok("https://n0132-sas.example.net".to_owned())
        );
        assert_eq!(
            heavy_base(
                &transport.base,
                "n0132-sas.rack7.proxy-zone.net",
                &transport.hosts
            ),
            Err(Declined::Elsewhere)
        );
    }

    #[test]
    fn an_added_domain_carries_the_configured_port_and_keeps_a_named_one() {
        // A named domain does not change the source of the port: the port of
        // the configured address, unless `/hosts` named one.
        let under = HeavyHosts::Under {
            domains: vec!["proxy-zone.net".to_owned()],
            ignored: Vec::new(),
        };

        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "n0132-sas.rack7.proxy-zone.net",
                &under
            ),
            Ok("https://n0132-sas.rack7.proxy-zone.net:8443".to_owned())
        );
        assert_eq!(
            heavy_base(
                "https://cluster.example.net:8443",
                "n0132-sas.rack7.proxy-zone.net:9013",
                &under
            ),
            Ok("https://n0132-sas.rack7.proxy-zone.net:9013".to_owned())
        );
    }

    #[test]
    fn a_dotless_configured_name_keeps_its_label_rule_when_a_domain_is_added() {
        // The client looks for `YT_PROXY=hume` as a *label* of the discovered
        // name and not as a domain (refer to `same_domain`). An added domain
        // must keep that: `Under` is the label rule and the domains together,
        // and the domains do not replace the label rule. `YT_PROXY_SUFFIX`
        // makes this case possible without a resolver search list, which is the
        // cause to pin it.
        let under = HeavyHosts::Under {
            domains: vec!["proxy-zone.net".to_owned()],
            ignored: Vec::new(),
        };

        assert_eq!(
            heavy_base("https://hume", "n0008-sas.hume.yt.example.net", &under),
            Ok("https://n0008-sas.hume.yt.example.net".to_owned()),
            "the label rule still applies"
        );
        assert_eq!(
            heavy_base("https://hume", "n0132-sas.rack7.proxy-zone.net", &under),
            Ok("https://n0132-sas.rack7.proxy-zone.net".to_owned()),
            "and the added domain applies beside it"
        );
        assert_eq!(
            heavy_base("https://hume", "hume.evil.com", &under),
            Err(Declined::Elsewhere),
            "and neither admits the cluster's name in a host's position"
        );
    }

    #[test]
    fn a_bracketed_address_has_to_hold_an_ipv6_literal() {
        // An IPv6 literal with no brackets is not a correct URL authority, and
        // with brackets it is. A second colon with no brackets means that this
        // is not one host and one port.
        assert_eq!(
            routed_anywhere("http://[2a02:6b8::1]:8000", "[2a02:6b8::2]:9013"),
            Some("http://[2a02:6b8::2]:9013".to_owned())
        );
        assert_eq!(
            routed_anywhere("http://[2a02:6b8::1]:8000", "[2a02:6b8::2]"),
            Some("http://[2a02:6b8::2]:8000".to_owned()),
            "the configured port carries through a bracketed name too"
        );
        assert_eq!(
            routed_anywhere("http://cluster.example.net", "2a02:6b8::2"),
            None
        );
        assert_eq!(
            routed_anywhere("http://cluster.example.net", "n0132:9013:9014"),
            None
        );

        // This form is the cause to examine the brackets and not only count
        // colons. A test against `ureq` 3.3 showed that this parses with the
        // host `[n0132.example.com]`. `ureq` removes brackets only from an IPv6
        // literal, so no DNS answers it. The token does not go out, and for
        // that cause the second-colon rule accepted the name. But the cost is
        // that the client keeps the address, and each heavy command fails when
        // it resolves the address. The failures continue for the life of the
        // client.
        for shape in [
            "[n0132.example.com]evil.attacker.com",
            "[n0132.example.com]",
            "[n0132.example.com]:9013",
            "[2a02:6b8::2]junk",
            "[2a02:6b8::2]:junk",
            "[2a02:6b8::2]:",
            "[2a02:6b8::2",
            "[]",
            "[]:9013",
            // A port is digits, for each of the two forms of name.
            "n0132.example.net:",
            "n0132.example.net:90a3",
            ":9013",
        ] {
            assert_eq!(
                routed_anywhere("http://cluster.example.net", shape),
                None,
                "{shape:?} was accepted as a host name"
            );
        }
    }

    #[test]
    fn a_routed_failure_names_the_host_it_went_to() {
        // Without the name, the report is about an address that is not in the
        // code of the caller. The client selected it from a list that the
        // cluster gave, and then told nothing about the selection.
        let failed = routed_to(
            ClientError::Http {
                command: "write_table".to_owned(),
                status: 502,
                body: String::new(),
            },
            "https://n0132-sas.example.net:9013",
        );

        assert!(
            failed
                .to_string()
                .starts_with("write_table at n0132-sas.example.net:9013:"),
            "{failed}"
        );

        // Each variant that carries a command gets the same change. The
        // variants that carry none do not change.
        let local = routed_to(
            ClientError::Config("no proxy".to_owned()),
            "https://n0132-sas.example.net:9013",
        );
        assert_eq!(local.to_string(), "no proxy");
    }

    #[test]
    fn a_cluster_on_loopback_is_not_asked_where_its_heavy_proxies_are() {
        // The address that a proxy publishes for itself is its own. A client
        // connects to a cluster at `localhost` through a port mapping or an SSH
        // tunnel. Through these, that address is not reachable from this
        // machine. If the client uses it, each upload goes nowhere.
        for local in [
            "http://localhost:8000",
            "http://LOCALHOST",
            "http://127.0.0.1:8000",
            "http://127.99.1.4",
            "https://[::1]:443",
            "http://0.0.0.0:8000",
        ] {
            assert!(is_local(local), "{local}");
        }

        for remote in [
            "https://cluster.example.net",
            "http://cluster.example.net:8000",
            "https://10.0.0.7",
            "https://[2a02:6b8::1]:443",
            // The most important one: a host that only has the *name* of the
            // local host is the machine of a different owner.
            "https://localhost.example.net",
        ] {
            assert!(!is_local(remote), "{remote}");
        }
    }

    #[test]
    fn the_host_is_read_out_of_the_address_without_its_furniture() {
        assert_eq!(
            host_of("https://cluster.example.net/"),
            "cluster.example.net"
        );
        assert_eq!(
            host_of("http://cluster.example.net:8000"),
            "cluster.example.net"
        );
        assert_eq!(host_of("cluster.example.net:8000"), "cluster.example.net");
        // An IPv6 literal has brackets and many colons. For that cause the port
        // is not all the text after the first colon.
        assert_eq!(host_of("http://[2a02:6b8::1]:8000"), "2a02:6b8::1");
        assert_eq!(
            host_of("http://user:pass@cluster.example.net"),
            "cluster.example.net"
        );
    }

    #[test]
    fn only_a_heavy_command_asks_where_to_go() {
        // A transport configured with a host that it cannot connect to. If a
        // light command asks `/hosts`, the call tries to connect and fails, and
        // does not answer immediately with the configured address.
        let transport = Transport::new(
            "http://cluster.invalid:8000",
            None,
            Duration::from_millis(50),
        );

        for light in [
            Repeatable::Freely,
            Repeatable::WithMutationId,
            Repeatable::Never,
        ] {
            let destination = transport.base_for(light);
            assert!(
                matches!(destination, Destination::Configured(_)),
                "{light:?} went looking for a heavy proxy"
            );
            assert_eq!(destination.address(), "http://cluster.invalid:8000");
        }
    }

    /// A pool of only these hosts, set as if `/hosts` answered immediately
    /// before.
    fn pooled(transport: &Transport, hosts: &[&str]) {
        *lock(&transport.heavy) = HeavyProxy::Pool(HeavyPool {
            hosts: hosts.iter().map(|host| (*host).to_owned()).collect(),
            fetched: Instant::now(),
        });
    }

    /// The destination that a failed command reports as its route.
    fn discovered(base: &str) -> Destination<'static> {
        Destination::Discovered(base.to_owned())
    }

    /// The hosts that a seeded pool keeps, or `None` when the state is not a
    /// pool.
    fn pool_of(transport: &Transport) -> Option<Vec<String>> {
        match &*lock(&transport.heavy) {
            HeavyProxy::Pool(pool) => Some(pool.hosts.clone()),
            _ => None,
        }
    }

    #[test]
    fn a_rejected_certificate_drops_the_host_and_a_wrong_command_does_not() {
        // The check is here because a TLS listener that gives a bad certificate
        // is not necessary for it. A certificate declined as `NotValidForName`
        // is a decision about one host, but it permits no retry and is not
        // `worth_asking_again`. If the removal has one of the two predicates as
        // a gate, the client stays on the one bad host until the window
        // elapses. The removal must occur also when the predicate of the lookup
        // does not agree.
        let mut transport =
            Transport::new("https://cluster.example.net", None, Duration::from_secs(1));
        transport.set_proxy_discovery(true);
        pooled(
            &transport,
            &[
                "https://n0132-sas.example.net",
                "https://n0133-sas.example.net",
            ],
        );

        let rejected: Result<()> = Err(ClientError::Transport {
            command: "write_table".to_owned(),
            source: Box::new(ureq::Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid peer certificate: certificate not valid for name \
                 \"n0132-sas.example.net\"; certificate is only valid for [\"cluster.example.net\"]",
            ))),
        });
        let reported = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0132-sas.example.net"),
            rejected,
        );

        assert!(reported.is_err());
        assert_eq!(
            pool_of(&transport).as_deref(),
            Some(&["https://n0133-sas.example.net".to_owned()][..]),
            "the host whose certificate was rejected stayed in the pool"
        );

        // The other part of the predicate. An error about the *request*, for
        // example a table that is not there, is equally incorrect at a
        // different proxy. Thus it removes nothing from the pool.
        let wrong_command: Result<()> = Err(ClientError::Http {
            command: "write_table".to_owned(),
            status: 404,
            body: String::new(),
        });
        let reported = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0133-sas.example.net"),
            wrong_command,
        );

        assert!(reported.is_err());
        assert_eq!(
            pool_of(&transport).as_deref(),
            Some(&["https://n0133-sas.example.net".to_owned()][..]),
            "a mistaken command evicted a perfectly good host"
        );
    }

    #[test]
    fn a_response_too_large_leaves_the_host_that_served_it_in_the_pool() {
        // The predicate assertions in `the_cap_counts_…` show this one layer
        // up. This test shows the result that they are for. There is a pool of
        // two, a `read_file` larger than the limit, and the question of which
        // item caused the error.
        let mut transport =
            Transport::new("https://cluster.example.net", None, Duration::from_secs(1));
        transport.set_proxy_discovery(true);
        let both = [
            "https://n0132-sas.example.net".to_owned(),
            "https://n0133-sas.example.net".to_owned(),
        ];
        let seed = |transport: &Transport| {
            pooled(
                transport,
                &[
                    "https://n0132-sas.example.net",
                    "https://n0133-sas.example.net",
                ],
            );
        };

        // The form of this error before the client gives it a class: the
        // `BodyExceedsLimit` of `ureq` in a `Transport`. It is not an `Io`
        // error, so `rejected_the_certificate` cannot limit it, and the
        // predicate is `true` for a host that made no error.
        seed(&transport);
        let as_it_was: Result<()> = Err(ClientError::Transport {
            command: "read_file".to_owned(),
            source: Box::new(ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT)),
        });
        let _ = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0132-sas.example.net"),
            as_it_was,
        );
        assert_eq!(
            pool_of(&transport).as_deref(),
            Some(&["https://n0133-sas.example.net".to_owned()][..]),
            "the old shape was supposed to evict the host — if it no longer \
             does, the half of this test that follows has stopped proving \
             anything"
        );

        // And the form that it has after that. The host served the request
        // correctly, and the response is equally large at a different proxy.
        seed(&transport);
        let now: Result<()> = Err(body_failure(
            "read_file",
            RESPONSE_LIMIT,
            ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT),
        ));
        let reported = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0132-sas.example.net"),
            now,
        );

        assert!(reported.is_err());
        assert_eq!(
            pool_of(&transport).as_deref(),
            Some(&both[..]),
            "a response too large to hold cost the pool a healthy data proxy"
        );
    }

    #[test]
    fn a_response_too_large_keeps_the_way_past_it() {
        // `routed_to` names the proxy to which a routed command went: it
        // appends " at <host>" to the command. `ResponseTooLarge` is the one
        // error with a command that it does not change, and the relation is
        // easy to miss. The message offers the streaming alternative of the
        // same command, and `error::streaming_advice` finds that alternative by
        // a comparison of the full command name. Thus a change of the name
        // removes the advice.
        //
        // A `ResponseTooLarge` arm together with the other arms fails here, and
        // that is the function of this test. An edit that changes all the
        // variants equally must read this comment. If not, a caller finds the
        // problem: the message tells that a file was too large and does not
        // tell what to do.
        let reported = routed_to(
            body_failure(
                "read_file",
                RESPONSE_LIMIT,
                ureq::Error::BodyExceedsLimit(0),
            ),
            "https://n0132-sas.example.net",
        );

        let message = reported.to_string();
        assert!(message.contains("read_file_streaming"), "{message}");
        assert!(!message.contains(" at n0132-sas"), "{message}");

        // The variants on each side of it continue to get the host. Thus this
        // is a deliberate exception and not a `routed_to` that does not
        // operate.
        let neighbour = routed_to(
            ClientError::Decode {
                command: "read_file".to_owned(),
                reason: "cut short".to_owned(),
            },
            "https://n0132-sas.example.net",
        );
        assert!(
            neighbour.to_string().contains(" at n0132-sas"),
            "{neighbour}"
        );
    }

    #[test]
    fn a_pool_with_nobody_left_falls_back() {
        // After the removal of the last host, the state is not a pool of zero
        // to divide by: it is the fallback state. The fallback also *ends*: the
        // subsequent heavy command after the window asks the cluster again. A
        // test with a listener pins that:
        // `an_emptied_pool_asks_the_cluster_again_after_the_window` in
        // tests/request_shape.rs.
        let mut transport =
            Transport::new("https://cluster.example.net", None, Duration::from_secs(1));
        transport.set_proxy_discovery(true);
        pooled(&transport, &["https://n0132-sas.example.net"]);

        let refused: Result<()> = Err(ClientError::Http {
            command: "write_table".to_owned(),
            status: 503,
            body: String::new(),
        });
        let _ = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0132-sas.example.net"),
            refused,
        );

        assert!(
            matches!(&*lock(&transport.heavy), HeavyProxy::FellBack { .. }),
            "an emptied pool did not fall back"
        );
    }

    #[test]
    fn a_discovered_host_that_spells_the_configured_address_is_still_dropped() {
        // `/hosts` can name the configured host: for example, the caller
        // configured a heavy proxy that the coordinator also lists.
        // `heavy_base` then builds a base URL with the same bytes as the
        // configured URL. A comparison of addresses to decide "was this command
        // routed?" reads that failure as the selection of the caller. The host
        // that drains then stays in the pool, and commands select it again
        // while it drains. The error gets a sentence that routing is off, which
        // is false. For that cause `Destination` carries the fact, and the
        // address does not imply it.
        let mut transport = Transport::new(
            "https://n0132-sas.example.net",
            None,
            Duration::from_secs(1),
        );
        transport.set_proxy_discovery(true);
        pooled(
            &transport,
            &[
                "https://n0132-sas.example.net",
                "https://n0133-sas.example.net",
            ],
        );

        let drained: Result<()> = Err(ClientError::Http {
            command: "write_table".to_owned(),
            status: 503,
            body: String::new(),
        });
        let reported = transport.after_heavy(
            Repeatable::Heavy,
            &discovered("https://n0132-sas.example.net"),
            drained,
        );

        assert!(
            reported
                .expect_err("a 503 is a failure")
                .to_string()
                .starts_with("write_table at n0132-sas.example.net:"),
            "a routed failure at the configured host's own name went unattributed"
        );
        assert_eq!(
            pool_of(&transport).as_deref(),
            Some(&["https://n0133-sas.example.net".to_owned()][..]),
            "the host was spared the drop for spelling the configured address"
        );
    }

    #[test]
    fn starting_an_operation_still_joins_the_transaction() {
        // The exception that makes the list a list and not "all commands about
        // operations". An operation can run in a transaction, and for that
        // cause nobody can see its output until the launcher commits.
        let params = map([("operation_type", string("map"))]);
        assert!(
            transport(Some("3-5d231-10001-db88"))
                .in_transaction("start_operation", &params)
                .expect("not refused")
                .is_some()
        );
    }

    #[test]
    fn ureq_follows_no_redirect_for_any_transport() {
        // This does not mean "this client accepts no redirect": it accepts a
        // redirect to the same origin. The answer uses the credentials, the
        // origin and the body together, and no `ureq` setting combines them.
        // Thus `ureq` must return the 3xx for `Transport::redirect` to read.
        assert_eq!(authenticated().agent.config().max_redirects(), 0);
        assert_eq!(transport(None).agent.config().max_redirects(), 0);
    }

    #[test]
    fn changing_the_timeout_keeps_the_redirect_policy() {
        // `set_timeout` builds the agent again, so it is the one place where
        // the policy can go away, for a caller that only calls
        // `Client::with_timeout`.
        let mut transport = authenticated();
        transport.set_timeout(Duration::from_secs(30));

        assert_eq!(transport.agent.config().max_redirects(), 0);
        assert_eq!(
            transport.agent.config().timeouts().global,
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn a_location_is_resolved_against_the_address_it_came_from() {
        let request = "http://proxy.example.net:8000/api/v4/exists?path=//tmp";

        // Absolute: used as it is.
        assert_eq!(
            resolve(request, "https://data.example.net/api/v4/read_table").as_deref(),
            Some("https://data.example.net/api/v4/read_table")
        );
        // Network-path reference: the scheme stays and the host does not.
        assert_eq!(
            resolve(request, "//data.example.net/api/v4").as_deref(),
            Some("http://data.example.net/api/v4")
        );
        // Absolute path: the canonical form of the same request from the
        // balancer.
        assert_eq!(
            resolve(request, "/api/v4/exists?path=//tmp").as_deref(),
            Some("http://proxy.example.net:8000/api/v4/exists?path=//tmp")
        );
        // Relative path: against the directory, without the query of the
        // request.
        assert_eq!(
            resolve(request, "read_table").as_deref(),
            Some("http://proxy.example.net:8000/api/v4/read_table")
        );
        // A reference with no path keeps the path of the request (RFC 3986
        // §5.3). If it goes back to the directory, a changed command becomes a
        // `404` on `/api/v4/`.
        assert_eq!(
            resolve(request, "?path=//other").as_deref(),
            Some("http://proxy.example.net:8000/api/v4/exists?path=//other")
        );
        // A fragment alone also keeps the query.
        assert_eq!(
            resolve(request, "#frag").as_deref(),
            Some("http://proxy.example.net:8000/api/v4/exists?path=//tmp#frag")
        );
        // The fragment of the base is not part of the base for the resolution.
        assert_eq!(
            resolve("http://h/api/v4/exists?path=//tmp#old", "?path=//other").as_deref(),
            Some("http://h/api/v4/exists?path=//other")
        );
        // The reference can be relative only to the root.
        assert_eq!(
            resolve("http://h", "?path=//tmp").as_deref(),
            Some("http://h?path=//tmp")
        );
        assert_eq!(
            resolve("http://h", "read_table").as_deref(),
            Some("http://h/read_table")
        );
        // Whitespace is header padding, not part of the address.
        assert_eq!(
            resolve(request, "  /hosts  ").as_deref(),
            Some("http://proxy.example.net:8000/hosts")
        );
        // There is nothing to resolve.
        assert_eq!(resolve(request, ""), None);
        assert_eq!(resolve("proxy.example.net", "/hosts"), None);
    }

    #[test]
    fn a_scheme_is_told_from_a_path() {
        assert!(has_scheme("https://h/x"));
        assert!(has_scheme("HTTP://h/x"));
        // A colon in a path is not a scheme, and a colon after a path is also
        // not one.
        assert!(!has_scheme("/api/v4/read:table"));
        assert!(!has_scheme("//h/x"));
        assert!(!has_scheme("read_table"));
        assert!(!has_scheme("://h"));
        // A scheme cannot start with a digit.
        assert!(!has_scheme("8000:80"));
    }

    #[test]
    fn an_origin_is_scheme_host_and_port() {
        assert!(same_origin(
            "http://proxy.example.net/api/v4/exists",
            "http://proxy.example.net/api/v4/read_table?path=//tmp"
        ));
        // A default port is the port.
        assert!(same_origin("https://h/x", "https://h:443/x"));
        assert!(same_origin(
            "http://H.example.net/x",
            "http://h.example.net/x"
        ));
        // Each part of an origin, one at a time.
        assert!(!same_origin("http://h/x", "https://h/x"));
        assert!(!same_origin("http://h/x", "http://other/x"));
        assert!(!same_origin("http://h/x", "http://h:8000/x"));
        // The URL that reads as `real.example.net` and connects to the other
        // host.
        assert!(!same_origin(
            "http://real.example.net/x",
            "http://real.example.net@evil.example.net/x"
        ));
        // The function fails closed and does not call two URLs that it cannot
        // parse equal.
        assert!(!same_origin("not a url", "not a url"));
        assert!(!same_origin("ftp://h/x", "ftp://h/x"));
    }

    #[test]
    fn the_heavy_commands_are_the_ones_that_carry_a_stream() {
        // The advice at the end of a declined redirect is "go to a heavy
        // proxy", and only a heavy command can use it. Each command that this
        // crate sends to a heavy proxy is here.
        // `a_command_goes_to_a_heavy_proxy_exactly_when_it_is_on_the_heavy_list`
        // makes sure which commands those are.
        for command in [
            "read_table",
            "write_table",
            "read_file",
            "write_file",
            "get_job_input",
            "get_job_stderr",
            "lookup_rows",
            "select_rows",
            "insert_rows",
            "delete_rows",
        ] {
            assert!(HEAVY.contains(&command), "{command}");
        }
        // And the one command that only a raw command can send.
        assert!(HEAVY.contains(&"read_blob_table"));
        for command in ["create", "exists", "start_operation", "get_job", "hosts"] {
            assert!(!HEAVY.contains(&command), "{command}");
        }
    }

    /// A keep-alive stub proxy that records the request line of each request
    /// that it serves. `GET /hosts` gets `hosts` (404 for `None`). Each other
    /// request gets a 200 `{"value"=%true}`, which no data method decodes, so
    /// each call ends after its one request. Returns the address and the
    /// record.
    fn recording_proxy(hosts: Option<String>) -> (String, Arc<Mutex<Vec<String>>>) {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = listener.local_addr().expect("has an address");
        let seen = Arc::new(Mutex::new(Vec::new()));

        let record = Arc::clone(&seen);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let hosts = hosts.clone();
                let record = Arc::clone(&record);
                // One thread for each connection: the client can open a second
                // connection while the first is in the pool.
                std::thread::spawn(move || {
                    let mut reader = std::io::BufReader::new(stream.try_clone().expect("clones"));
                    loop {
                        let head = drain_request(&mut reader);
                        let Some(line) = head.lines().next() else {
                            return;
                        };
                        let (status, body) = match (line.starts_with("GET /hosts "), &hosts) {
                            (true, Some(list)) => (200, list.clone()),
                            (true, None) => (404, String::new()),
                            (false, _) => (200, r#"{"value"=%true}"#.to_owned()),
                        };
                        record
                            .lock()
                            .expect("nothing panicked holding it")
                            .push(line.to_owned());
                        let reply = format!(
                            "HTTP/1.1 {status} .\r\nContent-Type: application/x-yt-yson-text\r\n\
                             Content-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if stream.write_all(reply.as_bytes()).is_err() {
                            return;
                        }
                    }
                });
            }
        });

        (format!("http://{address}"), seen)
    }

    /// The command names in a recorded list of request lines. `/hosts` is not a
    /// command and is not in the result.
    fn commands_in(seen: &Mutex<Vec<String>>) -> Vec<String> {
        seen.lock()
            .expect("nothing panicked holding it")
            .iter()
            .filter_map(|line| line.split(' ').nth(1)?.strip_prefix("/api/v4/"))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn a_command_goes_to_a_heavy_proxy_exactly_when_it_is_on_the_heavy_list() {
        // `Repeatable::Heavy` at a call site routes a command. `HEAVY` gives a
        // declined redirect of the command the heavy-proxy advice, and keeps
        // the command out of a batch. Each modeled data method, and three light
        // methods, go through a control proxy that names one heavy proxy. The
        // test makes sure that the two sets are the same in the two directions.
        // The pool has one host, and a 200 answer that does not decode does not
        // remove the host.
        use crate::{Client, SkiffFormat, SkiffSchema, SkiffSchemaRef, SkiffWireType};
        use ytsaurus_api::{LookupOptions, Row, SelectOptions};

        let (heavy, heavy_seen) = recording_proxy(None);
        let named = heavy.trim_start_matches("http://");
        let (control, control_seen) = recording_proxy(Some(format!(r#"["{named}"]"#)));
        let client = Client::new(&control)
            .with_retries(RetryPolicy::none())
            .with_proxy_discovery(true);
        let skiff = SkiffFormat::new(vec![SkiffSchemaRef::Inline(SkiffSchema::tuple([
            SkiffSchema::named("n", SkiffWireType::Int64),
        ]))])
        .expect("one named tuple is a valid format");
        let key = [Row::new().with("k", 1_i64)];

        let _ = client.write_table("//tmp/t", b"");
        let _ = client.write_table_rows(
            "//tmp/t",
            [std::collections::BTreeMap::from([("n", 1_i64)])],
        );
        let _ = client.write_skiff_table("//tmp/t", b"", &skiff);
        let _ = client.write_file("//tmp/f", b"x");
        let _ = client.read_table("//tmp/t");
        let _ = client.read_table_streaming("//tmp/t");
        let _ = client.read_skiff_table("//tmp/t", &skiff);
        let _ = client.read_file("//tmp/f");
        let _ = client.read_file_streaming("//tmp/f");
        let _ = client.get_job_input("1-2-3-4", "5-6-7-8");
        let _ = client.get_job_stderr("1-2-3-4", "5-6-7-8");
        let _ = client.lookup_rows_dynamic("//tmp/d", &key, &LookupOptions::default());
        let _ = client.select_rows_dynamic("* from [//tmp/d]", &SelectOptions::default());
        let _ = client.insert_rows_dynamic("//tmp/d", &key, &Default::default());
        let _ = client.delete_rows_dynamic("//tmp/d", &key, &Default::default());
        let _ = client.exists("//tmp");
        let _ = client.create("table", "//tmp/t");
        let _ = client.get("//tmp/@id");

        let routed = commands_in(&heavy_seen);
        let stayed = commands_in(&control_seen);
        for command in &routed {
            assert!(
                is_heavy(command),
                "{command} went to a heavy proxy and is not on HEAVY"
            );
        }
        for command in &stayed {
            assert!(
                !is_heavy(command),
                "{command} is on HEAVY and went to the configured address"
            );
        }
        let routed: std::collections::BTreeSet<&str> = routed.iter().map(String::as_str).collect();
        let listed: std::collections::BTreeSet<&str> = HEAVY
            .iter()
            .copied()
            .filter(|command| *command != "read_blob_table")
            .collect();
        assert_eq!(routed, listed, "the configured address served {stayed:?}");
    }

    /// Serves one response with `payload`, and returns the address for the
    /// request.
    ///
    /// `gzip` selects if the bytes go out compressed, which is the subject of
    /// these tests. With compression, the bytes on the wire and the bytes in
    /// the `Vec` are different quantities. It is important which of them the
    /// limit counts.
    ///
    /// The listener is on its own thread and is dropped with the thread.
    /// Nothing here tries again, so the listener lives for one accepted
    /// connection.
    fn serving(payload: &[u8], gzip: bool) -> String {
        serving_as("200 OK", payload, gzip)
    }

    /// [`serving`] with a selected status line, for example
    /// `"503 Service Unavailable"`.
    fn serving_as(status: &'static str, payload: &[u8], gzip: bool) -> String {
        use std::io::Write;

        let (encoding, body) = if gzip {
            use flate2::{Compression, write::GzEncoder};
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(payload).expect("compresses");
            (
                "Content-Encoding: gzip\r\n",
                encoder.finish().expect("finishes"),
            )
        } else {
            ("", payload.to_vec())
        };

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = listener.local_addr().expect("has an address");

        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accepts");
            let mut reader = std::io::BufReader::new(stream.try_clone().expect("clones"));
            drain_request(&mut reader);

            let mut reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\n\
                 {encoding}Content-Length: {}\r\n\r\n",
                body.len()
            )
            .into_bytes();
            reply.extend_from_slice(&body);
            stream.write_all(&reply).ok();
            stream.flush().ok();
        });

        format!("http://{address}")
    }

    /// Serves `sent` with a `Content-Length` of `declared` and closes the
    /// connection: a body that the network cut after `sent.len()` bytes.
    fn serving_cut_short(status: &'static str, sent: &'static [u8], declared: usize) -> String {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = listener.local_addr().expect("has an address");

        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accepts");
            let mut reader = std::io::BufReader::new(stream.try_clone().expect("clones"));
            drain_request(&mut reader);

            let mut reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                 Content-Length: {declared}\r\n\r\n"
            )
            .into_bytes();
            reply.extend_from_slice(sent);
            stream.write_all(&reply).ok();
            stream.flush().ok();
            stream.shutdown(std::net::Shutdown::Both).ok();
        });

        format!("http://{address}")
    }

    /// Serves a gzip body that does not end and decodes to nothing.
    ///
    /// The wire backstop is the only guard against this case. It is the cause
    /// for which [`wire_budget`] stays although the limit counts decoded bytes.
    /// An empty deflate *stored* block is five bytes (`00 00 00 ff ff`). A
    /// stream of them makes `flate2` loop **in one `read`**: it uses input and
    /// gives no output. [`CapReader`] gets no new call, so `left` does not
    /// change and the count does not get to the limit on decoded bytes.
    ///
    /// The body is chunked, so there is no length to disagree with, and the
    /// thread writes until the client stops the read.
    fn serving_endless_empty_deflate() -> String {
        serving_endless_empty_deflate_as("200 OK")
    }

    /// [`serving_endless_empty_deflate`] with a selected status line.
    fn serving_endless_empty_deflate_as(status: &'static str) -> String {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = listener.local_addr().expect("has an address");

        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accepts");
            let mut reader = std::io::BufReader::new(stream.try_clone().expect("clones"));
            drain_request(&mut reader);

            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\n\
                 Content-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n"
            );
            if stream.write_all(head.as_bytes()).is_err() {
                return;
            }

            // A correctly formed gzip header, and then a member that is all
            // framing and no content, while a reader reads.
            let mut empty_blocks = Vec::new();
            for _ in 0..256 {
                empty_blocks.extend_from_slice(&[0x00, 0x00, 0x00, 0xff, 0xff]);
            }
            let mut payload = vec![0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff];
            payload.extend_from_slice(&empty_blocks);

            loop {
                let framed = format!("{:x}\r\n", payload.len());
                if stream.write_all(framed.as_bytes()).is_err()
                    || stream.write_all(&payload).is_err()
                    || stream.write_all(b"\r\n").is_err()
                    || stream.flush().is_err()
                {
                    return;
                }
                payload.clone_from(&empty_blocks);
            }
        });

        format!("http://{address}")
    }

    /// Reads one full request from `reader` (the head, and the body if there is
    /// one) and returns the head. The head is empty after the client closes the
    /// connection.
    ///
    /// This is not a parser. It does only what is necessary to find the end of
    /// a request. The body part is there because of `upload`: its request *is*
    /// a stream, and `ureq` sends it chunked. If a listener answers before it
    /// reads the body, the client writes into a socket that nobody drains.
    fn drain_request(reader: &mut impl std::io::BufRead) -> String {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return head,
                Ok(_) if line == "\r\n" => break,
                Ok(_) => head.push_str(&line),
            }
        }

        let header = |name: &str| {
            head.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name)
                    .then(|| value.trim().to_owned())
            })
        };

        if header("transfer-encoding").is_some_and(|value| value.eq_ignore_ascii_case("chunked")) {
            // `<hex length>\r\n`, the bytes, `\r\n`. A length of zero is the
            // end.
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return head;
                }
                let Ok(size) = usize::from_str_radix(line.trim(), 16) else {
                    return head;
                };
                let mut chunk = vec![0; size + 2];
                if reader.read_exact(&mut chunk).is_err() || size == 0 {
                    return head;
                }
            }
        }

        if let Some(length) = header("content-length").and_then(|value| value.parse().ok()) {
            let mut body = vec![0_u8; length];
            let _ = reader.read_exact(&mut body);
        }
        head
    }

    /// `n` bytes that gzip cannot make smaller, the same `n` bytes on each run.
    ///
    /// The source is a xorshift and not a constant, and that is necessary.
    /// `vec![7; 4096]` compresses to almost nothing, so a boundary test with it
    /// cannot find the case where the *wire* is larger than the `Vec`. The wire
    /// backstop must have space for that case.
    fn incompressible(n: usize) -> Vec<u8> {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        (0..n)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 33) as u8
            })
            .collect()
    }

    /// A transport that keeps `limit` decoded bytes and no more.
    fn capped(base: &str, limit: u64) -> Transport {
        let mut transport = Transport::new(base, None, Duration::from_secs(10));
        transport.set_response_limit(limit);
        transport
    }

    /// A `read_file` through the real `send`, with a limit of `limit` decoded
    /// bytes.
    fn read_file_capped(base: &str, limit: u64) -> Result<Vec<u8>> {
        capped(base, limit).send(
            base,
            Method::Get,
            "read_file",
            &map([("path", string("//tmp/f"))]),
            &Payload::None,
        )
    }

    /// A `write_table` through the real `upload`, with the same limit.
    fn upload_capped(base: &str, limit: u64) -> Result<Vec<u8>> {
        capped(base, limit).upload(
            Method::Put,
            "write_table",
            &map([("path", string("//tmp/t"))]),
            &mut std::io::empty(),
        )
    }

    #[test]
    fn the_cap_counts_the_bytes_held_and_not_the_bytes_transferred() {
        // The documentation makes this claim. The `limit()` of `ureq` alone
        // cannot keep it. That limit is *below* the gzip decoder, so it is a
        // limit for the wire and not for the `Vec`. This body is 40 000 bytes
        // of zeros. It is much larger than a limit of 4 096 bytes. Compressed,
        // it is so small that a limit on the wire does not find it.
        //
        // A cluster measurement gave the same result. A file of 5 000 000 zero
        // bytes arrives in 4 892 bytes, and `ureq` with a limit of 100 000
        // returns all five million.
        let error = read_file_capped(&serving(&vec![0_u8; 40_000], true), 4_096)
            .expect_err("the cap is reached");

        assert!(
            matches!(error, ClientError::ResponseTooLarge { limit: 4_096, .. }),
            "{error:?}"
        );

        // A change of the call site to an inline `Transport { .. }` fails this
        // test. That is not only a worse message. `BodyExceedsLimit` is not an
        // `Io` error, so the three predicates that examine the contents of a
        // `Transport` all accept it. The client then *tries the read again*,
        // and a heavy read removes the host from the pool although the host
        // served the request correctly.
        //
        // After sufficient such errors the pool is empty. During the fallback
        // window, the refusal of the control proxy then answers writes that are
        // not related. A caller that only asked for a large file gets that
        // result.
        assert!(!crate::retry::is_retriable(&error), "{error}");
        assert!(!crate::retry::worth_asking_again(&error), "{error}");
        assert!(!crate::retry::attributable_to_the_host(&error), "{error}");

        // And the message gives the two items that are necessary for the
        // caller: the limit, and the method to call as an alternative.
        // `transport error: the response body is larger than request limit:
        // 536870912` gave not one of the two.
        let message = error.to_string();
        assert!(message.contains("4096"), "{message}");
        assert!(message.contains("read_file_streaming"), "{message}");
    }

    #[test]
    fn a_body_of_exactly_the_cap_is_not_over_it() {
        // The `LimitReader` of `ureq` gives an error on the subsequent `read`
        // after its budget is zero. `read_to_end` always makes that read to
        // find the end. Thus the limit that it applies is one byte smaller than
        // the limit in its error. A body with the same number of bytes as the
        // limit is not larger than the limit.
        //
        // This is the part of the boundary that belongs to `CapReader`, and
        // only that part. The payload compresses to almost nothing, so the wire
        // guard decides nothing here. A change of `read` to
        // `read as u64 >= self.left` fails here. The part that belongs to the
        // wire guard, a body that is *larger* on the wire than in the `Vec`, is
        // `the_wire_backstop_leaves_room_for_a_body_it_must_not_refuse`. There
        // are two tests and not one. Thus the removal of one test cannot remove
        // the pin of the two boundaries with no report.
        let held = read_file_capped(&serving(&vec![7_u8; 4_096], true), 4_096)
            .unwrap_or_else(|e| panic!("fits exactly, but {e}"));
        assert_eq!(held, vec![7_u8; 4_096]);

        // And one more byte does not fit, for each of the two encodings. Each
        // of the two guards can be the one that finds it.
        for gzip in [true, false] {
            let error = read_file_capped(&serving(&vec![7_u8; 4_097], gzip), 4_096)
                .expect_err("one byte past the cap");
            assert!(
                matches!(error, ClientError::ResponseTooLarge { limit: 4_096, .. }),
                "gzip={gzip}: {error:?}"
            );
        }
    }

    #[test]
    fn the_wire_backstop_leaves_room_for_a_body_it_must_not_refuse() {
        // The limit counts decoded bytes, so the backstop below the decoder
        // must admit the size of the largest permitted body *when compressed*.
        // Compressed is not always smaller. Deflate makes data that it cannot
        // compress larger, so a body of the limit can be larger than the limit
        // on the wire. Measured here with `flate2`: 4 096 incompressible bytes
        // become 4 119 bytes of gzip. A budget of `limit + 1` declines that:
        // the guard for responses larger than the documented limit declines a
        // response that is in the limit (refer to `wire_budget`).
        let awkward = incompressible(4_096);
        let compressed = {
            use std::io::Write;
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(&awkward).expect("compresses");
            encoder.finish().expect("finishes").len()
        };
        assert!(
            compressed > 4_096,
            "this needs a body gzip makes bigger, and {compressed} is not one"
        );

        let held = read_file_capped(&serving(&awkward, true), 4_096)
            .unwrap_or_else(|e| panic!("{compressed} wire bytes for 4096 held, and {e}"));
        assert_eq!(held, awkward);

        // And the simpler case, which was the first cause for the margin. With
        // no encoding, the two guards count the same bytes, and the guard of
        // `ureq` gives its error on the read that finds the end. A budget of
        // `limit` fails the two parts of this test.
        let held = read_file_capped(&serving(&vec![7_u8; 4_096], false), 4_096)
            .unwrap_or_else(|e| panic!("uncompressed and exactly the cap, but {e}"));
        assert_eq!(held, vec![7_u8; 4_096]);
    }

    #[test]
    fn an_endless_body_that_decodes_to_nothing_is_still_bounded() {
        // The cause for which the wire backstop stays although the limit counts
        // decoded bytes. A chunked stream of empty deflate stored blocks
        // decodes to nothing, so `CapReader` uses no byte of its budget.
        // `flate2` loops *in* one `read`, so `CapReader` also gets no new call
        // in which to find the problem. Only the limit below the decoder stops
        // this.
        //
        // The read is on its own thread with a deadline, because this test pins
        // no answer, not an incorrect answer. Without the backstop the read
        // does not return, and a test that hangs shows nothing.
        let (done, answer) = std::sync::mpsc::channel();
        let base = serving_endless_empty_deflate();
        std::thread::spawn(move || {
            let _ = done.send(read_file_capped(&base, 4_096));
        });

        let outcome = answer
            .recv_timeout(Duration::from_secs(20))
            .expect("a body that never ends must still be refused, and was not");
        let error = outcome.expect_err("nothing decoded, so there is nothing to hand back");
        assert!(
            matches!(error, ClientError::ResponseTooLarge { limit: 4_096, .. }),
            "{error:?}"
        );
    }

    #[test]
    fn the_cap_a_transport_is_built_with_is_the_documented_one() {
        // `set_response_limit` lets each test near this one use 4 KiB and not
        // half a gigabyte. It can also let the limit become a different value
        // with no report. A default of `u64::MAX` disables the guard in the
        // full crate, and all those tests continue to pass. This is the one
        // assertion that reads the number itself.
        let transport = Transport::new("https://cluster.example.net", None, Duration::from_secs(1));
        assert_eq!(transport.response_limit, RESPONSE_LIMIT);
        assert_eq!(RESPONSE_LIMIT, 512 * 1024 * 1024);
    }

    /// `head`, `spaces` spaces, then `tail`: megabytes decoded, a small number
    /// of kilobytes of gzip.
    fn expanding(head: &[u8], spaces: usize, tail: &[u8]) -> Vec<u8> {
        let mut payload = head.to_vec();
        payload.resize(head.len() + spaces, b' ');
        payload.extend_from_slice(tail);
        payload
    }

    #[test]
    fn an_error_body_past_the_cap_is_cut_and_says_so() {
        // Approximately 300 bytes of gzip on the wire, 256 KiB decoded: 64
        // times the limit, which the wire alone does not get to.
        let payload = expanding(b"<html>proxy overloaded</html>", 256 * 1024, b"");
        let status = "503 Service Unavailable";

        let base = serving_as(status, &payload, true);
        let opened = capped(&base, 4_096)
            .open(
                Method::Get,
                "read_table",
                &map([("path", string("//tmp/t"))]),
            )
            .map(|_| ());

        let base = serving_as(status, &payload, true);
        let fetched = capped(&base, 4_096).fetch("/hosts", "hosts").map(|_| ());

        for (what, outcome) in [("open", opened), ("fetch", fetched)] {
            let error = outcome.expect_err(what);
            let ClientError::Http { status, body, .. } = &error else {
                panic!("{what}: {error:?}");
            };
            assert_eq!(*status, 503, "{what}");
            assert!(
                body.starts_with("<html>proxy overloaded</html>"),
                "{what}: {body}"
            );
            assert!(body.contains("cut at 4096 bytes"), "{what}: {body}");
            assert!(!body.contains("bytes total"), "{what}: {body}");
            assert!(body.len() < 512, "{what}: {} bytes", body.len());
        }
    }

    #[test]
    fn a_hosts_answer_past_the_cap_is_refused() {
        // Correct JSON that names one host, 256 KiB decoded, some hundred bytes
        // on the wire.
        let payload = expanding(b"[", 256 * 1024, b"\"n1.example.net\"]");
        let base = serving(&payload, true);
        let error = capped(&base, 4_096)
            .heavy_hosts()
            .expect_err("the answer is past the cap");

        assert!(
            matches!(
                &error,
                ClientError::ResponseTooLarge { command, limit: 4_096 } if command == "hosts"
            ),
            "{error:?}"
        );
        // The router asks again after a refresh interval, not after
        // `HOSTS_RETRY_AFTER`.
        assert!(!crate::retry::worth_asking_again(&error), "{error}");

        let base = serving(b"[\"n1.example.net\"]", true);
        let hosts = capped(&base, 4_096).heavy_hosts().expect("a small answer");
        assert_eq!(hosts, ["n1.example.net"]);
    }

    #[test]
    fn an_error_body_is_read_no_further_than_the_cap() {
        const LIMIT: u64 = 4_096;

        /// `left` bytes of `x`. It counts the bytes that a reader gets.
        struct Source {
            left: u64,
            pulled: u64,
        }
        impl std::io::Read for Source {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = self.left.min(buf.len() as u64) as usize;
                buf[..n].fill(b'x');
                self.left -= n as u64;
                self.pulled += n as u64;
                Ok(n)
            }
        }

        // The source offers 256 times the limit. The reader gets one byte more
        // than the limit and does not ask for the rest.
        let mut source = Source {
            left: 256 * LIMIT,
            pulled: 0,
        };
        let body = render_error_body(&mut source, LIMIT);
        assert_eq!(source.pulled, LIMIT + 1);
        assert!(
            body.ends_with("(cut at 4096 bytes, the rest unread)"),
            "{body}"
        );
        assert!(body.len() < 512, "{} bytes", body.len());

        // A body with the same number of bytes as the limit is complete, and
        // the message gives its length.
        let mut source = Source {
            left: LIMIT,
            pulled: 0,
        };
        let body = render_error_body(&mut source, LIMIT);
        assert_eq!(source.pulled, LIMIT);
        assert!(body.ends_with("(4096 bytes total)"), "{body}");
        assert!(!body.contains("cut at"), "{body}");
    }

    #[test]
    fn an_error_body_that_is_not_utf8_is_quoted_by_its_bytes() {
        // 0xFF is not UTF-8 in each position, and each becomes U+FFFD, three
        // bytes of text. The total in the message is that of the body, not of
        // its text.
        let replaced = "\u{FFFD}".repeat(133);

        let whole = render_error_body(&[0xFF; 4_096][..], 8_192);
        assert_eq!(whole, format!("{replaced}… (4096 bytes total)"));

        let cut = render_error_body(&[0xFF; 8_192][..], 4_096);
        assert_eq!(
            cut,
            format!("{replaced}… (cut at 4096 bytes, the rest unread)")
        );

        // Short, so the message shows it in full, although it is not UTF-8.
        assert_eq!(render_error_body(&b"bad \xFF"[..], 4_096), "bad \u{FFFD}");
    }

    #[test]
    fn an_error_body_and_a_hosts_answer_are_read_under_the_response_limit() {
        // The tests above decrease the limit to get to it. This test keeps the
        // limit that a transport is built with, `RESPONSE_LIMIT`, and gives
        // `open` and `fetch` bodies of 2 MiB decoded. The client reads them in
        // full, and not with a smaller limit of their own.
        let error_payload = expanding(b"<html>proxy overloaded</html>", 2 * 1024 * 1024, b"");
        let whole = format!("({} bytes total)", error_payload.len());
        let status = "503 Service Unavailable";

        let base = serving_as(status, &error_payload, true);
        let opened = Transport::new(&base, None, Duration::from_secs(10))
            .open(
                Method::Get,
                "read_table",
                &map([("path", string("//tmp/t"))]),
            )
            .map(|_| ());

        let base = serving_as(status, &error_payload, true);
        let fetched = Transport::new(&base, None, Duration::from_secs(10))
            .fetch("/hosts", "hosts")
            .map(|_| ());

        for (what, outcome) in [("open", opened), ("fetch", fetched)] {
            let error = outcome.expect_err(what);
            let ClientError::Http { status, body, .. } = &error else {
                panic!("{what}: {error:?}");
            };
            assert_eq!(*status, 503, "{what}");
            assert!(body.ends_with(&whole), "{what}: {body}");
        }

        let hosts_payload = expanding(b"[", 2 * 1024 * 1024, b"\"n1.example.net\"]");
        let base = serving(&hosts_payload, true);
        let hosts = Transport::new(&base, None, Duration::from_secs(10))
            .heavy_hosts()
            .expect("2 MiB is inside the response limit");
        assert_eq!(hosts, ["n1.example.net"]);
    }

    #[test]
    fn an_endless_error_body_that_decodes_to_nothing_is_still_bounded() {
        // `an_endless_body_that_decodes_to_nothing_is_still_bounded` for the
        // branch that is not 2xx: only the wire limit in `error_body` stops
        // this read, so without it the call does not return. On threads with a
        // deadline for the same cause.
        let status = "503 Service Unavailable";
        let (done, answer) = std::sync::mpsc::channel();

        let opened = done.clone();
        let base = serving_endless_empty_deflate_as(status);
        std::thread::spawn(move || {
            let outcome = capped(&base, 4_096)
                .open(
                    Method::Get,
                    "read_table",
                    &map([("path", string("//tmp/t"))]),
                )
                .map(|_| ());
            let _ = opened.send(("open", outcome));
        });

        let base = serving_endless_empty_deflate_as(status);
        std::thread::spawn(move || {
            let outcome = capped(&base, 4_096).fetch("/hosts", "hosts").map(|_| ());
            let _ = done.send(("fetch", outcome));
        });

        for _ in 0..2 {
            let (what, outcome) = answer
                .recv_timeout(Duration::from_secs(20))
                .expect("an error body that never ends must still be cut, and was not");
            let error = outcome.expect_err(what);
            let ClientError::Http { status, body, .. } = &error else {
                panic!("{what}: {error:?}");
            };
            assert_eq!(*status, 503, "{what}");
            // The read stopped below the decoder, with nothing decoded. The
            // note tells that, and does not claim a cut at the decoded limit.
            let wire = wire_budget(4_096);
            assert!(
                body.contains(&format!("cut after {wire} bytes on the wire, 0 decoded")),
                "{what}: {body}"
            );
            assert!(!body.contains("cut at"), "{what}: {body}");
        }
    }

    #[test]
    fn a_hosts_answer_cut_by_the_network_is_told_by_its_status() {
        // 2xx: the answer itself is incomplete, a `Transport` error that
        // permits a retry, so the router asks again after `HOSTS_RETRY_AFTER`.
        let base = serving_cut_short("200 OK", b"[\"n1.exa", 64);
        let error = Transport::new(&base, None, Duration::from_secs(10))
            .fetch("/hosts", "hosts")
            .expect_err("the answer is incomplete");
        assert!(matches!(error, ClientError::Transport { .. }), "{error:?}");
        assert!(crate::retry::worth_asking_again(&error), "{error}");

        // Not 2xx: the status decided, so the error is `Http`. The message
        // keeps what arrived and tells that it is not the full body.
        let base = serving_cut_short("400 Bad Request", b"{\"message\":\"no", 64);
        let error = Transport::new(&base, None, Duration::from_secs(10))
            .fetch("/hosts", "hosts")
            .expect_err("the status is 400");
        let ClientError::Http { status, body, .. } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(*status, 400);
        assert!(
            body.starts_with("{\"message\":\"no… (14 bytes read, then: "),
            "{body}"
        );
        assert!(!crate::retry::worth_asking_again(&error), "{error}");
    }

    #[test]
    fn a_hosts_answer_that_is_not_utf8_is_refused() {
        let base = serving(b"[\"n1.\xffexample.net\"]", false);
        let error = Transport::new(&base, None, Duration::from_secs(10))
            .heavy_hosts()
            .expect_err("the answer is not UTF-8");
        assert!(
            matches!(&error, ClientError::Decode { command, .. } if command == "hosts"),
            "{error:?}"
        );
    }

    #[test]
    fn a_response_this_client_will_not_hold_fails_the_upload_that_got_it() {
        // An upload always reads its answer, because a body that the client
        // does not read keeps the connection out of the pool. The client
        // deliberately ignores each other error of that read. The status line
        // told that the write was done, and the client sends a heavy command
        // one time. An error there fails a completed write.
        //
        // This error is different. `raw_command_upload` returns the `Vec` as
        // *the answer*. If the client ignores an answer that is too large, the
        // command returns nothing. That is the silent corruption that the limit
        // changes into a refusal. A change of the arm to `=> Vec::new()` fails
        // here, and no other test finds it.
        let error = upload_capped(&serving(&vec![0_u8; 40_000], true), 4_096)
            .expect_err("the answer is past the cap");

        assert!(
            matches!(error, ClientError::ResponseTooLarge { limit: 4_096, .. }),
            "{error:?}"
        );

        // And the client continues to return an answer that fits, so the
        // refusal above is about the size of the answer and not about uploads.
        let body = upload_capped(&serving(b"{\"value\"={}}", true), 4_096).expect("fits");
        assert_eq!(body, b"{\"value\"={}}");
    }

    #[test]
    fn a_body_over_the_cap_blames_the_request_and_not_the_proxy_that_served_it() {
        // The message for each command, without a socket. Each buffered read
        // names its own streaming alternative, and a command that has none
        // promises nothing.
        let file = body_failure(
            "read_file",
            RESPONSE_LIMIT,
            ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT),
        )
        .to_string();
        assert!(file.contains("536870912"), "{file}");
        assert!(file.contains("read_file_streaming"), "{file}");

        let table = body_failure(
            "read_table",
            RESPONSE_LIMIT,
            ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT),
        )
        .to_string();
        assert!(table.contains("read_table_streaming"), "{table}");

        let get = body_failure(
            "get",
            RESPONSE_LIMIT,
            ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT),
        )
        .to_string();
        assert!(!get.contains("streaming"), "{get}");

        // The limit in the message is the one that the caller can plan with,
        // not the one that `ureq` got. `read_capped` gives `ureq` the larger
        // `wire_budget(limit)`, so that a body with the same number of decoded
        // bytes as the limit also passes the wire guard.
        let quoted = body_failure(
            "read_file",
            RESPONSE_LIMIT,
            ureq::Error::BodyExceedsLimit(RESPONSE_LIMIT + 1),
        )
        .to_string();
        assert!(quoted.contains("536870912"), "{quoted}");
    }

    #[test]
    fn a_body_cut_short_is_still_the_network_failure_it_always_was() {
        // The other part, and the cause for which the division is a `match` and
        // not a new class for all errors. A connection cut while the body
        // arrives is the same failure as one cut a packet before that. It is a
        // cause to wait and, for a heavy command, a cause to try a different
        // host.
        let error = body_failure(
            "read_file",
            RESPONSE_LIMIT,
            ureq::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            )),
        );

        assert!(matches!(error, ClientError::Transport { .. }), "{error:?}");
        assert!(crate::retry::is_retriable(&error), "{error}");
        assert!(crate::retry::attributable_to_the_host(&error), "{error}");
    }

    #[test]
    fn a_deadline_is_shared_out_and_then_refused() {
        let command = "exists";
        // No deadline: there is nothing to divide, and nothing to decline.
        assert!(remaining(None, command).expect("no deadline").is_none());

        let ahead = Instant::now() + Duration::from_secs(30);
        let left = remaining(Some(ahead), command)
            .expect("still time")
            .expect("a bound");
        assert!(left <= Duration::from_secs(30) && left > Duration::from_secs(29));

        // The deadline is expired. The report is the timeout that it is, and a
        // `Transport` error. Thus the retry policy uses it as it uses a timeout
        // that occurred in a request.
        let error = remaining(Some(Instant::now() - Duration::from_millis(1)), command)
            .expect_err("the budget is gone");
        assert!(matches!(error, ClientError::Transport { .. }), "{error:?}");
        assert!(error.to_string().contains("timeout"), "{error}");
        assert!(crate::retry::is_retriable(&error), "{error:?}");
    }
}
