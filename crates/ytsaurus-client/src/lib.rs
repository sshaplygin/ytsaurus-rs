//! A [YTsaurus](https://ytsaurus.tech) client through HTTP API v4: static
//! tables, Cypress, transactions, files, batched commands and operations. A
//! Python installation is not necessary. [`create_client`] (or
//! `create_rpc_client` for the RPC proxy) gives access to dynamic tables. The
//! two functions return [`ytsaurus_api::TableClient`], which is the same
//! interface for each transport.
//!
//! # Example
//!
//! ```no_run
//! use ytsaurus_client::{Client, Column, ColumnType, MapSpec, TableSchema};
//!
//! # #[derive(serde::Serialize, serde::Deserialize)]
//! # struct Contact { name: String, age: i64 }
//! # fn main() -> Result<(), ytsaurus_client::ClientError> {
//! let client = Client::from_env()?; // YT_PROXY, and the yt CLI's token
//!
//! // A static table, as Rust values.
//! let schema = TableSchema::new([
//!     Column::new("name", ColumnType::Utf8),
//!     Column::new("age", ColumnType::Int64),
//! ]);
//! client.create_table("//tmp/contacts", &schema)?;
//! client.write_table_rows("//tmp/contacts", &[Contact { name: "Ann".into(), age: 31 }])?;
//! let rows: Vec<Contact> = client.read_table_rows("//tmp/contacts")?;
//!
//! // A map operation running a Rust worker.
//! client.upload_worker("target/.../my_job", "//tmp/my_job")?;
//! let spec = MapSpec::new("./my_job", ["//tmp/contacts"], ["//tmp/output"])
//!     .with_local_file("//tmp/my_job");
//! let id = client.start_map(&spec)?;
//! client.wait_for_operation(&id)?;
//! # Ok(())
//! # }
//! ```
//!
//! [`Client::from_env`] gives the environment variables that it reads.
//! [`Client::wait_for_operation`] gives the failed jobs and the end of their
//! stderr in [`ClientError::OperationFailed`]. [`Client::attach_operation`]
//! returns an [`Operation`] handle for an operation that a different process
//! started. The handle can suspend the operation, change its parameters, finish
//! it or wait for it. With [`Client::start_transaction`], the changes of a
//! sequence of commands become available at the same time, or not at all. Table
//! and file data go to the heavy proxies that the cluster gives in `/hosts`
//! (refer to [`Client::with_proxy_discovery`]).
//!
//! # Features
//!
//! | Feature | Default | |
//! | --- | --- | --- |
//! | `tls` | on | `rustls`, and thus `https://` proxies. Off where you cross-compile a worker binary to musl. |
//! | `platform-verifier` | off | The client uses the certificate store of the operating system, not the Mozilla bundle. |
//! | `derive` | off | `#[derive(TableRow)]`: a table schema that the derive makes from the row struct. |
//! | `rpc` | off | `create_rpc_client`, the RPC proxy as a second transport. Adds tokio and prost as dependencies. |
//! | `tracing` | off | A span for each attempt, and retry messages as `WARN` events. |
//!
//! `rpc` and `tracing` must stay off in worker builds: a worker must contain
//! only the code that it uses. No feature is necessary to send a `traceparent`
//! ([`TraceContext`]).
//!
//! # More information
//!
//! - [The crate
//!   README](https://github.com/sshaplygin/ytsaurus-rs/blob/main/crates/ytsaurus-client/README.md)
//!   has an example for each area.
//! - [The protocol
//!   reference](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md)
//!   gives the cluster behavior that this client uses, as observed on a
//!   cluster.
//! - [`ytsaurus-job`](https://docs.rs/ytsaurus-job) is the runtime for the
//!   worker side of an operation.

#![warn(missing_docs)]

use std::time::{Duration, Instant};

mod batch;
mod dynamic;

// ---------------------------------------------------------------------------
// One interface, two transports
// ---------------------------------------------------------------------------

/// Connects through HTTP API v4 and returns the same interface as
/// `create_rpc_client`. This function is the equivalent of `CreateClient` in
/// the C++ client.
///
/// # Errors
///
/// At this time this function returns no error.
///
/// ```no_run
/// # fn main() -> Result<(), ytsaurus_api::Error> {
/// use ytsaurus_api::{LookupOptions, Row, TableClient};
///
/// let client = ytsaurus_client::create_client("localhost:8000")?;
/// let key = Row::new().with("key", 1i64);
/// let rows = client.lookup_rows("//tmp/table", &[key], &LookupOptions::default())?;
/// # Ok(())
/// # }
/// ```
pub fn create_client(
    proxy: &str,
) -> std::result::Result<Box<dyn ytsaurus_api::TableClient>, ytsaurus_api::Error> {
    Ok(Box::new(Client::new(proxy)))
}

/// Connects through HTTP with a token.
///
/// # Errors
///
/// At this time this function returns no error.
pub fn create_client_with_token(
    proxy: &str,
    token: impl Into<String>,
) -> std::result::Result<Box<dyn ytsaurus_api::TableClient>, ytsaurus_api::Error> {
    Ok(Box::new(Client::with_token(proxy, token)))
}

/// Connects to an RPC proxy and returns the same interface as
/// [`create_client`]. `CreateRpcClient` is its equivalent in the C++ client.
/// The `rpc` feature is necessary. The RPC client is pre-release (refer to
/// [rpc-compatibility.md](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/rpc-compatibility.md)).
///
/// ```no_run
/// # #[cfg(feature = "rpc")]
/// # fn main() -> Result<(), ytsaurus_api::Error> {
/// // The only line that differs from the HTTP example of `create_client`.
/// let client = ytsaurus_client::create_rpc_client("localhost:8011")?;
/// # Ok(())
/// # }
/// # #[cfg(not(feature = "rpc"))]
/// # fn main() {}
/// ```
///
/// Connects to the one RPC proxy at `address`, not an HTTP proxy, without
/// discovery (`discover_proxies` gives the list). Calls from many threads are
/// correct and use its connection together. One thread at a time does its I/O.
/// The async `ytsaurus_rpc::Client` is for many requests at the same time.
///
/// # Errors
///
/// Returns [`ytsaurus_api::Error::Transport`] if the client cannot start its
/// runtime or cannot connect to the RPC proxy.
#[cfg(feature = "rpc")]
pub fn create_rpc_client(
    address: &str,
) -> std::result::Result<Box<dyn ytsaurus_api::TableClient>, ytsaurus_api::Error> {
    Ok(Box::new(ytsaurus_rpc::blocking::Client::connect(address)?))
}

/// Connects to an RPC proxy with a token.
///
/// # Errors
///
/// The errors are those of [`create_rpc_client`].
#[cfg(feature = "rpc")]
pub fn create_rpc_client_with_token(
    address: &str,
    token: impl Into<String>,
) -> std::result::Result<Box<dyn ytsaurus_api::TableClient>, ytsaurus_api::Error> {
    Ok(Box::new(
        ytsaurus_rpc::blocking::Client::builder(address)
            .token(token)
            .connect()?,
    ))
}

/// Errors.
pub mod error;
mod http;
mod jobs;
/// Cypress locks.
pub mod lock;
#[cfg(doctest)]
mod non_exhaustive_variants;
mod observe;
/// The operation handle, and the input and the result of its commands.
pub mod operation;
/// Table paths that have attributes.
pub mod path;
mod retry;
/// Table schemas.
pub mod schema;
mod spec;
/// Streaming table I/O.
pub mod stream;
/// The trace that a request is a part of.
pub mod trace;
mod transaction;
mod unique;
mod worker;
/// Constructors for YSON documents, for specifications that this crate has no
/// type for.
pub mod yson_build;

pub use crate::batch::BatchRequest;
pub use crate::error::{ClientError, RedirectRefusal, Result};
pub use crate::http::Method;
pub use crate::jobs::{JobFailure, JobInfo, error_summary};
pub use crate::lock::{Lock, LockMode};
pub use crate::operation::{
    Operation, OperationEvent, OperationFilter, OperationInfo, OperationList, OperationParameters,
    OperationStatus,
};
pub use crate::path::{Key, RowRange, TablePath};
pub use crate::retry::{MutationId, Repeatable, RetryPolicy};
pub use crate::schema::{Column, ColumnType, SortOrder, TableRow, TableSchema};
// The derive and the trait have the same name, as with `serde::Serialize`.
pub use crate::spec::{
    EraseSpec, MapReduceSpec, MapSpec, MergeMode, MergeSpec, OperationType, ReduceSpec,
    RemoteCopySpec, SortSpec, VanillaSpec, VanillaTask,
};
pub use crate::stream::{FileReader, ResponseReader, TableReader};
pub use crate::trace::TraceContext;
pub use crate::transaction::Transaction;
pub use ytsaurus_format::DataFormat;
#[cfg(feature = "derive")]
pub use ytsaurus_helpers::TableRow;
pub use ytsaurus_skiff::{
    Format as SkiffFormat, Schema as SkiffSchema, SchemaRef as SkiffSchemaRef,
    WireType as SkiffWireType,
};

use crate::http::{Payload, Transport};
use ytsaurus_skiff::Decoder as SkiffDecoder;
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, from_slice};

/// The default timeout of a request.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

/// The interval at which [`Client::wait_for_operation`] asks the cluster for
/// progress.
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// The number of failed jobs that a failed operation reports. The jobs of one
/// operation usually fail for the same cause.
const REPORTED_JOBS: u32 = 3;

/// The quantity of the stderr of a job, from its end, that goes into the error
/// message.
const STDERR_EXCERPT: usize = 4096;

/// The location of the file cache of the cluster. It is the path of the Python
/// wrapper, thus the client uses the same cache as an installation that has
/// one.
const DEFAULT_FILE_CACHE: &str = "//tmp/yt_wrapper/file_storage/new_cache";

/// The location of a worker when the file cache does not accept it: the scratch
/// directory of the users. The client reports a refusal in this directory and
/// does not try a different location.
const UNCACHED_UPLOAD_DIR: &str = "//tmp";

/// `Access denied`: the code that [`Client::upload_worker_cached`] reads as
/// "the file cache does not accept this caller".
const ACCESS_DENIED: i64 = 901;

/// The `{value=…}` in which API v4 puts a structured answer. The decoder
/// ignores unknown keys.
#[derive(serde::Deserialize)]
struct Envelope<T> {
    value: T,
}

/// A worker binary that [`Client::upload_worker_cached`] put on the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CachedFile {
    /// The Cypress path to give in a specification.
    pub path: String,
    /// The name to give the file in the sandbox of the job.
    ///
    /// The name of the cached node is the hash of the file. Thus, for a command
    /// (for example `./my_job`), the caller must give this name to
    /// [`MapSpec::with_local_file_named`].
    pub name: String,
    /// `true` if this call uploaded the file. `false` means that the file was
    /// in the cache.
    pub uploaded: bool,
    /// `true` if [`CachedFile::path`] is in the shared file cache. It is
    /// `false` only when the cache did not accept this caller and the worker
    /// went to `//tmp`.
    ///
    /// **Before you remove the node, make the decision from this field, not
    /// from `uploaded`.** If you remove a cached node, the shared entry is not
    /// available to all users. A node in `//tmp` that is not cached does not
    /// expire, and the caller must remove it.
    pub cached: bool,
}

/// The result of an upload through the file cache.
enum Cached {
    /// The file is in the cache, at this path.
    At(String),
    /// The cache did not accept this caller. [`Client::upload_worker_cached`]
    /// then uploads to a location that is not in the cache.
    Refused(ClientError),
}

/// A connection to one YTsaurus cluster.
#[derive(Debug, Clone)]
pub struct Client {
    transport: Transport,
    poll_interval: Duration,
    job_diagnostics: bool,
    file_cache: String,
}

impl Client {
    /// Connects to `proxy`, with no token.
    ///
    /// `proxy` can be a host only (`cluster.example.com`, for which the client
    /// uses HTTPS) or can have a scheme (`http://localhost:8000`).
    #[must_use]
    pub fn new(proxy: &str) -> Self {
        Self {
            transport: Transport::new(proxy, None, DEFAULT_TIMEOUT),
            poll_interval: DEFAULT_POLL_INTERVAL,
            job_diagnostics: true,
            file_cache: DEFAULT_FILE_CACHE.to_owned(),
        }
    }

    /// Connects to `proxy` and uses `token` for authentication.
    #[must_use]
    pub fn with_token(proxy: &str, token: impl Into<String>) -> Self {
        Self {
            transport: Transport::new(proxy, Some(token.into()), DEFAULT_TIMEOUT),
            poll_interval: DEFAULT_POLL_INTERVAL,
            job_diagnostics: true,
            file_cache: DEFAULT_FILE_CACHE.to_owned(),
        }
    }

    /// Connects with `YT_PROXY` and the token that the environment gives.
    ///
    /// The token comes from the first source that has one, as in the `yt` CLI:
    /// `YT_TOKEN`, the file that `YT_TOKEN_PATH` names, then `~/.yt/token`. The
    /// client trims a token from a file, thus a newline at its end does not
    /// prevent authentication. A file that it cannot read gives no token.
    ///
    /// A variable below that is not set has no effect, as in [`Client::new`]:
    ///
    /// | Variable | Effect |
    /// | --- | --- |
    /// | `YT_PROXY_SUFFIX` | Makes a cluster name that has no domain complete: `YT_PROXY=hume` with `YT_PROXY_SUFFIX=.yt.example.net` gives the address `hume.yt.example.net`. It applies only to a name with no dot, no colon and no `localhost` in it, which is the condition that the Go SDK uses. No builder method sets this suffix: in Rust, write the full address. |
    /// | `YT_CA_BUNDLE` | A PEM file of root certificates, for a cluster that uses a private CA. Without it, a connection to that cluster gives the error `invalid peer certificate: UnknownIssuer`. Each block must be an X.509 certificate. If one block is not, the client does not accept the file. The transport reads this variable, thus [`Client::new`] reads it too, and only in a build with the `tls` feature. |
    /// | `YT_HEAVY_PROXY_DOMAINS` | One more domain in which `/hosts` can name a heavy proxy. More than one domain is possible, with commas or spaces between them ([`Client::with_heavy_proxies_under`]). |
    /// | `YT_HEAVY_PROXIES_ANYWHERE` | `1`, `true` or `yes` removes the domain rule fully ([`Client::with_heavy_proxies_anywhere`]). |
    /// | `YT_FILE_CACHE` | The location where [`Client::upload_worker_cached`] keeps its files, for an installation of which the shared cache is read-only ([`Client::with_file_cache`]). |
    ///
    /// `YT_HEAVY_PROXIES_ANYWHERE` applies after `YT_HEAVY_PROXY_DOMAINS`, thus
    /// the wider rule applies. The environment can make the heavy-proxy rule
    /// wider, not narrower: [`Client::with_heavy_proxies_in`] has no variable.
    /// The client trims each value, and an empty value is the same as no value.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if `YT_PROXY` is not set or is empty.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(environment_value)
    }

    /// [`Client::from_env`] with the variables as a parameter, thus tests do
    /// not write the process environment. The token comes from
    /// [`token_from_environment`] in the two functions. This function trims
    /// each value and reads an empty value as not set, because each caller goes
    /// through it. The lookup does not do that work.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let value = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };

        let proxy = value("YT_PROXY").ok_or_else(|| {
            ClientError::Config(
                "YT_PROXY is not set; export it (for a local cluster: \
                 YT_PROXY=http://localhost:8000) or use Client::new"
                    .to_owned(),
            )
        })?;
        let proxy = expanded_proxy(&proxy, value("YT_PROXY_SUFFIX").as_deref());

        let mut client = match token_from_environment() {
            Some(token) => Self::with_token(&proxy, token),
            None => Self::new(&proxy),
        };

        if let Some(domains) = value("YT_HEAVY_PROXY_DOMAINS") {
            client = client.with_heavy_proxies_under(split_domains(&domains));
        }
        if value("YT_HEAVY_PROXIES_ANYWHERE").is_some_and(|value| truthy(&value)) {
            client = client.with_heavy_proxies_anywhere(true);
        }
        if let Some(cache) = value("YT_FILE_CACHE") {
            client = client.with_file_cache(cache);
        }

        Ok(client)
    }

    /// Sets the poll interval of [`Client::wait_for_operation`].
    #[must_use]
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Sets the request timeout. The default is two minutes.
    ///
    /// For a buffered command, the limit applies to each attempt from start to
    /// end. The redirects of one attempt use the same limit, and a retry gets a
    /// new limit. The client does not stop a streaming transfer
    /// ([`Client::read_table_streaming`], [`Client::write_table_rows`] and the
    /// related methods) in the middle of a table. There, the
    /// timeout is a limit on the time to connect, to send the request and to
    /// receive the response headers, not the data.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.transport.set_timeout(timeout);
        self
    }

    /// Sets how the client tries a failed request again. The default is five
    /// attempts with a delay that is two times longer after each attempt.
    /// [`RetryPolicy::none`] disables retries.
    ///
    /// The policy applies to light commands only. The client sends a heavy
    /// command (table, file and dynamic-table I/O) one time with each policy.
    /// The documentation says that a retry of a heavy command is not
    /// possible. A transaction makes a heavy command atomic.
    #[must_use]
    pub fn with_retries(mut self, policy: RetryPolicy) -> Self {
        self.transport.set_retries(policy);
        self
    }

    /// Sets the location where [`Client::upload_worker_cached`] keeps its
    /// files.
    ///
    /// The default is the `//tmp/yt_wrapper/file_storage/new_cache` of the
    /// Python wrapper. The other users of the installation use the same cache,
    /// and its entries expire as the installation sets. On a managed
    /// installation, an ordinary user cannot write to that default. An upload
    /// then becomes a plain upload, but nothing can remove an entry.
    /// `YT_FILE_CACHE` sets this location for [`Client::from_env`].
    #[must_use]
    pub fn with_file_cache(mut self, path: impl Into<String>) -> Self {
        self.file_cache = path.into();
        self
    }

    /// Sets if a heavy command asks the cluster for its destination.
    ///
    /// Heavy commands are table, file and row data: [`Client::write_table`],
    /// [`Client::read_table`], [`Client::write_file`], [`Client::read_file`],
    /// [`Client::upload_worker`], their streaming forms, and the four
    /// dynamic-table methods (for example [`Client::lookup_rows_dynamic`]). A
    /// control proxy does not accept them. Thus, by default, the first one asks
    /// `/hosts`, the client keeps the answer as a pool, and each one goes to a
    /// random member. Light commands stay on the configured address.
    ///
    /// - The refresh is lazy ([`Client::with_host_list_refresh_interval`]).
    /// - The client drops a host that fails a command for a cause of its own.
    ///   Only an empty pool uses the configured address, until the time of
    ///   [`Client::with_hosts_retry_after`] ends.
    /// - A cluster with no heavy proxy, or on loopback, uses the configured
    ///   address for all commands.
    /// - A discovered name must be in the configured domain. Its scheme and
    ///   port are the configured ones
    ///   ([`Client::with_heavy_proxies_anywhere`]).
    ///
    /// With `true`, the client asks on loopback too (a port-forward into a real
    /// installation). With `false`, each command goes to the configured address
    /// (a balancer that routes by role). Not one changes the hosts that the
    /// clone source resolved. [`Client::heavy_proxy`] shows the result (refer to
    /// [the protocol reference](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#where-a-heavy-command-goes)).
    #[must_use]
    pub fn with_proxy_discovery(mut self, enabled: bool) -> Self {
        self.transport.set_proxy_discovery(enabled);
        self
    }

    /// Lets `/hosts` name a heavy proxy that is not in the configured domain.
    ///
    /// Off by default: a discovered name must be the configured host or be in
    /// its parent domain. `https://cluster.example.net` uses
    /// `n0132-sas.example.net` and not `n0132-sas.somewhere-else.net`. A
    /// configured name with no dot must be a label that is not the leftmost
    /// one: `hume` uses `n0008-sas.hume.yt.example.net`. The client ignores
    /// other names. If it ignores a full `/hosts` answer, heavy commands go to
    /// the configured address and it says so one time. The symptom is
    /// `Control proxy may not serve heavy requests with input data` while
    /// [`Client::heavy_proxy`] shows a declined address.
    ///
    /// The rule is a safeguard against a typing error and a clearly foreign
    /// name, not for the token. [`Client::with_heavy_proxies_in`] is a
    /// boundary, and [`Client::with_heavy_proxies_under`] adds one domain. With
    /// the rule off, the configured address gives the scheme and port, and the
    /// client accepts no name that contains `://`, `/`, `@` or whitespace.
    ///
    /// ```
    /// let client = ytsaurus_client::Client::new("https://cluster.example.net")
    ///     .with_heavy_proxies_anywhere(true);
    /// ```
    ///
    /// Of these three setters, the last call applies. Not one changes the hosts
    /// that the clone source resolved.
    #[must_use]
    pub fn with_heavy_proxies_anywhere(mut self, enabled: bool) -> Self {
        self.transport.set_heavy_proxies_anywhere(enabled);
        self
    }

    /// Limits heavy commands to a list of proxies that you write by hand. This
    /// is the one setting that is a boundary for the token and not a heuristic.
    ///
    /// The client compares names without their ports and without case. The port
    /// comes from the configured address, or from the `/hosts` entry when the
    /// entry has one. The scheme comes from the configured address. The client
    /// does not accept a name that contains `://`, `/`, `@` or whitespace.
    ///
    /// ```
    /// use ytsaurus_client::Client;
    ///
    /// let client = Client::new("https://cluster.example.net")
    ///     .with_heavy_proxies_in(["n0132-sas.example.net", "n0133-sas.example.net"]);
    /// ```
    ///
    /// An empty list accepts nothing, thus each heavy command stays on the
    /// configured address, as with `with_proxy_discovery(false)`. Of this
    /// setter, [`Client::with_heavy_proxies_anywhere`] and
    /// [`Client::with_heavy_proxies_under`], the last call applies. Not one
    /// changes the hosts that the clone source resolved.
    #[must_use]
    pub fn with_heavy_proxies_in<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.transport
            .set_heavy_proxies_in(names.into_iter().map(Into::into).collect());
        self
    }

    /// Lets `/hosts` name a heavy proxy in a domain that you give here, and in
    /// the domain of the configured address.
    ///
    /// This is for an installation that publishes its heavy proxies in a
    /// different zone, for example `n0132-sas.rack7.proxy-zone.net` for
    /// `cluster.example.net`. The default rule accepts none of them, and a list
    /// that you write by hand becomes stale when a proxy changes.
    ///
    /// ```
    /// let client = ytsaurus_client::Client::new("https://cluster.example.net")
    ///     .with_heavy_proxies_under(["proxy-zone.net"]);
    /// ```
    ///
    /// A domain accepts itself and each name below it, without case. Space
    /// around it, a dot at its start or end, a `*` at its start, a scheme and a
    /// port are all permitted. The client drops an entry with no dot (`net`),
    /// because it accepts a full top-level domain.
    ///
    /// The domain of the configured address applies too, thus an empty list is
    /// the default. A second call replaces the first.
    /// `with_heavy_proxies_anywhere(false)` after this call discards these
    /// domains. This is a suffix rule, not a boundary
    /// ([`Client::with_heavy_proxies_in`]). Of the three setters, the last call
    /// applies, and not one changes the hosts that the clone source resolved.
    #[must_use]
    pub fn with_heavy_proxies_under<I, S>(mut self, domains: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.transport
            .set_heavy_proxies_under(domains.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the time limit for the `/hosts` lookup. The default is 800 ms.
    ///
    /// This limit is independent of [`Client::with_timeout`] and can be larger
    /// than it. When a lookup uses all of its time, heavy commands stay on the
    /// configured address. The first heavy command is frequently the first
    /// request of a client, thus DNS, TCP and a TLS handshake are in this
    /// limit.
    ///
    /// ```
    /// use std::time::Duration;
    /// use ytsaurus_client::Client;
    ///
    /// let client = Client::new("https://cluster.example.net")
    ///     .with_hosts_timeout(Duration::from_secs(3));
    /// ```
    #[must_use]
    pub fn with_hosts_timeout(mut self, timeout: Duration) -> Self {
        self.transport.set_hosts_timeout(timeout);
        self
    }

    /// Sets how long routing stays off after a fallback. The default is ten
    /// seconds.
    ///
    /// This time applies after a `/hosts` lookup fails for a cause that can go
    /// away, and after the client dropped each host of the pool. Heavy commands
    /// use the configured address, and the client asks the cluster again after
    /// this time. For a settled answer (no such endpoint, not a list of names,
    /// no heavy proxy) and for a failed refresh, the client waits for
    /// [`Client::with_host_list_refresh_interval`].
    #[must_use]
    pub fn with_hosts_retry_after(mut self, after: Duration) -> Self {
        self.transport.set_hosts_retry_after(after);
        self
    }

    /// Sets the maximum age of a `/hosts` answer before a heavy command asks
    /// again. The default is one minute.
    ///
    /// The default is the value that the documentation recommends. The refresh
    /// is lazy, as in the C++ SDK: the heavy command that finds a stale list
    /// asks first, and there is no background thread. After a failed refresh,
    /// the client keeps the answer that it has for one more interval. A refresh
    /// also puts back a host that the client dropped after a failure of that
    /// host (a refused connection, a 503, a certificate that does not agree
    /// with its name).
    ///
    /// ```
    /// use std::time::Duration;
    /// use ytsaurus_client::Client;
    ///
    /// let client = Client::new("https://cluster.example.net")
    ///     .with_host_list_refresh_interval(Duration::from_secs(300));
    /// ```
    ///
    /// With `Duration::ZERO`, the client asks again before each heavy command.
    /// `Duration::MAX` disables the refresh. With it, the client continues to
    /// drop a failed host, and an empty pool continues to use the fallback and
    /// to ask again.
    #[must_use]
    pub fn with_host_list_refresh_interval(mut self, interval: Duration) -> Self {
        self.transport.set_host_list_refresh_interval(interval);
        self
    }

    /// Enables or disables the failed-job report in
    /// [`Client::wait_for_operation`].
    ///
    /// The report is on by default: for a failed operation it uses one
    /// `list_jobs` call and a small number of `get_job_stderr` calls. The
    /// YTsaurus documentation tells users not to use `list_jobs` without the
    /// approval of an administrator. Where no administrator gave that approval,
    /// the report must be off.
    #[must_use]
    pub fn with_job_diagnostics(mut self, enabled: bool) -> Self {
        self.job_diagnostics = enabled;
        self
    }

    /// Binds this client to a transaction that is in progress.
    ///
    /// Each command that the client then sends is in that transaction. The
    /// exceptions are the dynamic-table and queue commands, and the
    /// `*_rows_dynamic` methods are in that group. They return
    /// [`ClientError::BoundTransaction`], and the client does not send them.
    /// Nothing pings the transaction here, thus it expires unless its owner or
    /// [`Client::ping_transaction`] pings it. [`Client::commit_transaction`] or
    /// [`Client::abort_transaction`] finishes it.
    ///
    /// This method uses no round trip and no thread.
    /// [`Client::attach_transaction`] uses the two.
    #[must_use]
    pub fn with_transaction(mut self, id: impl Into<String>) -> Self {
        self.transport.set_transaction(Some(id.into()));
        self
    }

    /// The transaction that this client is bound to, if there is one.
    #[must_use]
    pub fn transaction_id(&self) -> Option<&str> {
        self.transport.transaction()
    }

    /// Puts each request that this client sends into the trace of `context`.
    /// The client sends a `traceparent` header, and the proxy puts its span for
    /// each request in that trace. This process sends no trace data.
    ///
    /// ```
    /// use ytsaurus_client::{Client, TraceContext};
    ///
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// // A service passing on the trace it was called in.
    /// let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    /// let client = Client::new("http://localhost:8000")
    ///     .with_trace_context(&TraceContext::parse(incoming)?);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`TraceContext::new`] starts a trace for a program that no other program
    /// called. [`TraceContext::yt_trace_id`] gives the ID of the trace in the
    /// form that the logs and the UI of the cluster use.
    ///
    /// A [`Transaction`] that this client starts gets the context, and its
    /// pings get it too.
    #[must_use]
    pub fn with_trace_context(mut self, context: &TraceContext) -> Self {
        self.transport.set_trace(context);
        self
    }

    /// The `traceparent` header that this client sends, if it got one.
    #[must_use]
    pub fn traceparent(&self) -> Option<&str> {
        self.transport.trace()
    }

    /// The `tracestate` header that this client sends, if the context that it
    /// joined had one (refer to [`TraceContext::with_tracestate`]).
    #[must_use]
    pub fn tracestate(&self) -> Option<&str> {
        self.transport.tracestate()
    }

    /// Starts a transaction and pings it during the life of the handle.
    ///
    /// A change through the returned [`Transaction`] is not available to others
    /// until it commits. Without a commit, the cluster discards it:
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # let client = Client::from_env()?;
    /// # let rows: Vec<u8> = Vec::new();
    /// let tx = client.start_transaction()?;
    /// tx.create("table", "//tmp/out")?;   // no one else can see it yet
    /// tx.write_table("//tmp/out", &rows)?;
    /// tx.commit()?;                       // and now everyone can
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The transaction expires 30 seconds after its last ping (the cluster
    /// default). The handle pings it each ten seconds, counted from the send of
    /// the start. Thus a start slower than that (a retry can cause it) pings
    /// one time before it returns. [`Client::start_transaction_with`] changes
    /// the timeout. A drop of the handle aborts the transaction.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the start fails or its transaction expired.
    pub fn start_transaction(&self) -> Result<Transaction> {
        Transaction::start(self, transaction::DEFAULT_TRANSACTION_TIMEOUT)
    }

    /// Starts a transaction that expires `timeout` after its last ping.
    ///
    /// The handle pings three times in each timeout. Thus `timeout` sets how
    /// long the locks stay after a process stops and does not abort. The handle
    /// counts pings from the time when the client sent the start. Thus a start
    /// that continued for a ping interval or more (a start with a retry can)
    /// pings one time before it returns. The clock of the transaction started
    /// with the first attempt.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the start fails, or if the transaction that
    /// the start returned expired during the retries of the start.
    pub fn start_transaction_with(&self, timeout: Duration) -> Result<Transaction> {
        Transaction::start(self, timeout)
    }

    /// Attaches to a transaction that other code started, and pings it. This is
    /// the receiver side of [`Transaction::detach`].
    ///
    /// **A drop of this handle detaches and does not abort**, as in the C++
    /// client (a handle that this process started aborts), and an explicit
    /// [`Transaction::abort`] aborts. The ping interval comes from
    /// `#<id>/@timeout`. This method pings one time before it returns, because
    /// the timeout does not tell how much time is left. The two round trips use
    /// the client retry policy. Two attaches to one ID are independent, and the
    /// first commit or abort applies. [`Client::with_transaction`] and the
    /// ID-only commands use no ping thread.
    ///
    /// ```no_run
    /// # let (client, id) = (ytsaurus_client::Client::from_env()?, String::new());
    /// let tx = client.attach_transaction(&id)?;
    /// tx.create("table", "//tmp/out")?; // inside the shared transaction
    /// tx.commit()?;                     // and now published, by this process
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if there is no such transaction, if it expired,
    /// or if the client cannot read its timeout. The error gives the ID, which
    /// the cluster answer possibly does not give ([more data](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#handing-a-transaction-to-another-process)).
    pub fn attach_transaction(&self, id: &str) -> Result<Transaction> {
        Transaction::attach(self, id.to_owned())
    }

    /// Tells the cluster to keep a transaction, by ID only.
    ///
    /// This is for a process that has only the ID, for example between a
    /// [`Transaction::detach`] and the commit in a different process. A
    /// transaction expires when its timeout (30 seconds by default) ends after
    /// its last ping. This call is also the check with the lowest cost that a
    /// transaction is active.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the transaction expired, if something aborted
    /// it, or if there was no such transaction.
    pub fn ping_transaction(&self, id: &str) -> Result<()> {
        transaction::ping(self, id)
    }

    /// Commits a transaction by ID only, which makes all its changes available.
    ///
    /// The client sends the commit with a mutation ID, because **a commit is
    /// not idempotent**: the cluster answers a second commit with
    /// `No such transaction`. The mutation ID makes a retry of the commit the
    /// same commit.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the commit fails. This includes
    /// `No such transaction` for a transaction that expired, that something
    /// aborted, or that committed before.
    pub fn commit_transaction(&self, id: &str) -> Result<()> {
        transaction::commit_by_id(self, id)
    }

    /// Aborts a transaction by ID only, which discards all its changes.
    ///
    /// This call is idempotent, and [`Client::abort_operation`] is not: the
    /// abort of a transaction that committed, aborted, expired or was not there
    /// gives no error. It is safe in each cleanup path, and a retry is always
    /// permitted.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. With or without an error,
    /// the transaction expires when nothing pings it.
    pub fn abort_transaction(&self, id: &str) -> Result<()> {
        transaction::abort_by_id(self, id)
    }

    /// Asks the cluster for the heavy proxy with the smallest load, if it has
    /// one.
    ///
    /// Heavy commands find their route without this method (refer to
    /// [`Client::with_proxy_discovery`]). This method shows the address, or
    /// gives it to other code. It asks each time and uses nothing of the
    /// routing of the client. It reports the name as the cluster gave it,
    /// before the domain rules. A name here that uploads do not use is the
    /// symptom that [`Client::with_heavy_proxies_anywhere`] gives. It makes one
    /// attempt, and [`Client::with_hosts_timeout`] is its time limit.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, or if `/hosts` does not
    /// answer with a list of host names. Returns
    /// [`ClientError::ResponseTooLarge`] if the decoded answer is larger than
    /// the 512 MiB limit on each response that the client holds in memory.
    /// `Ok(None)` means that the cluster named no heavy proxy.
    pub fn heavy_proxy(&self) -> Result<Option<String>> {
        // The parser and the time limit of the transport, which automatic
        // routing also uses.
        Ok(self.transport.heavy_hosts()?.into_iter().next())
    }

    // ------------------------------------------------------------- Cypress

    /// Returns `true` if there is a Cypress node at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn exists(&self, path: &str) -> Result<bool> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.call(
            Method::Get,
            "exists",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;
        // `{"value"=%false;}`: the key is `value`, not the name of the command.
        Ok(matches!(
            self.value_field(&body, "value")?.node,
            YsonNode::Boolean(true)
        ))
    }

    /// Makes a Cypress node, for example `table`, `file` or `map_node`.
    ///
    /// Makes the parents that are missing, and gives no error if the node is
    /// there before the call.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn create(&self, node_type: &str, path: &str) -> Result<()> {
        let params = yson_build::map([
            ("path", yson_build::string(path)),
            ("type", yson_build::string(node_type)),
            ("recursive", yson_build::boolean(true)),
            ("ignore_existing", yson_build::boolean(true)),
        ]);
        self.transport.call(
            Method::Post,
            "create",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// Makes a table with a schema.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, Column, ColumnType, TableSchema};
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// # let client = Client::from_env()?;
    /// let schema = TableSchema::new([
    ///     Column::new("host", ColumnType::Utf8).required().key(),
    ///     Column::new("size", ColumnType::Int64).required(),
    /// ]);
    /// client.create_table("//tmp/visits", &schema)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This method **returns an error if there is a node at the path**, which
    /// [`Client::create`] does not. The cluster ignores the attributes of a
    /// `create` that it does not do, thus the schema from before stays.
    /// [`Client::alter_table`] changes the schema of a table that is there.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if the schema is one that the cluster
    /// does not accept, or [`ClientError`] if the request fails.
    pub fn create_table(&self, path: &str, schema: &TableSchema) -> Result<()> {
        // The local check comes first, thus the error names the column in one
        // sentence.
        schema
            .validate()
            .map_err(|reason| ClientError::Config(format!("{path}: {reason}")))?;

        let params = yson_build::map([
            ("path", yson_build::string(path)),
            ("type", yson_build::string("table")),
            ("recursive", yson_build::boolean(true)),
            // The schema goes in `attributes`: the cluster answers a top-level
            // `schema` with 200 and ignores it with no message.
            (
                "attributes",
                yson_build::map([("schema", schema.to_yson())]),
            ),
        ]);

        self.transport.call(
            Method::Post,
            "create",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// Changes the schema of a table that is on the cluster.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, Column, ColumnType, TableSchema};
    /// # let client = Client::from_env()?;
    /// # let host = Column::new("host", ColumnType::Utf8).required().key();
    /// # let size = Column::new("size", ColumnType::Int64).required();
    /// let referrer = Column::new("referrer", ColumnType::Utf8); // new, and optional
    /// client.alter_table("//tmp/visits", &TableSchema::new([host, size, referrer]))?;
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// **A table with rows accepts only changes that ask less of the rows.** It
    /// accepts a new optional column in each position, a column that becomes
    /// optional, and `strict` to non-strict. It does not accept a new required
    /// column, or the removal or a new name of a column. It also does not
    /// accept a different type, a change to sorted, or non-strict to `strict`,
    /// and each refusal names the column. An empty table accepts each change,
    /// thus a test on one proves nothing. A non-strict schema cannot get a
    /// named column ([more data](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#changing-a-schema)).
    ///
    /// # Errors
    ///
    /// [`ClientError::Config`] if the cluster accepts the schema for no table,
    /// or [`ClientError`] if it finds that the change is not compatible.
    pub fn alter_table(&self, path: &str, schema: &TableSchema) -> Result<()> {
        schema
            .validate()
            .map_err(|reason| ClientError::Config(format!("{path}: {reason}")))?;

        let params = yson_build::map([
            ("path", yson_build::string(path)),
            // The schema is top-level here. `create` gets it in `attributes`.
            ("schema", schema.to_yson()),
        ]);
        self.transport.call(
            Method::Post,
            "alter_table",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// The schema of a table, as the cluster keeps it.
    ///
    /// Returns the raw YSON. In it, each column has `required`, `type` and
    /// `type_v3`, independently of which one the writer gave, and the keys are
    /// in alphabetical order.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn table_schema(&self, path: &str) -> Result<YsonValue> {
        self.get(&format!("{path}/@schema"))
    }

    /// Removes a Cypress node.
    ///
    /// The node must be there, and a map node must be empty, thus a path with a
    /// typing error gives an error. [`Client::remove_tree`] removes a subtree.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if there is no such node, if it is a map node
    /// that is not empty, or if the request fails.
    pub fn remove(&self, path: &str) -> Result<()> {
        self.remove_with(path, false, false)
    }

    /// Removes a Cypress node and all the nodes below it. Gives no error if
    /// there is no such node.
    ///
    /// `recursive` with `force`: the call makes the path empty, with no
    /// condition on the node that is there.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn remove_tree(&self, path: &str) -> Result<()> {
        self.remove_with(path, true, true)
    }

    fn remove_with(&self, path: &str, recursive: bool, force: bool) -> Result<()> {
        let params = yson_build::map([
            ("path", yson_build::string(path)),
            ("recursive", yson_build::boolean(recursive)),
            ("force", yson_build::boolean(force)),
        ]);
        self.transport.call(
            Method::Post,
            "remove",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// The names of the children of a node.
    ///
    /// **Not sorted**: the sequence is that of the cluster.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, or if the cluster marks
    /// the answer `incomplete`. Also returns it if there is no such path or the
    /// path is not a map node (`"List" method is not supported`).
    pub fn list(&self, path: &str) -> Result<Vec<String>> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.call(
            Method::Get,
            "list",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        child_names(&self.value_field(&body, "value")?, path)
    }

    /// Copies a node, and makes the parents that are missing.
    ///
    /// Gives an error if `destination` is there. [`Client::copy_replacing`] is
    /// the method that overwrites.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn copy(&self, source: &str, destination: &str) -> Result<()> {
        self.transfer("copy", source, destination, false)
    }

    /// Copies a node and replaces the node at `destination`, if there is one.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn copy_replacing(&self, source: &str, destination: &str) -> Result<()> {
        self.transfer("copy", source, destination, true)
    }

    /// Moves a node, and makes the parents that are missing.
    ///
    /// Gives an error if `destination` is there. [`Client::move_replacing`]
    /// overwrites, which publishes a staging table in the place of the live
    /// table. The name is `move_node` because `move` is a Rust keyword.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn move_node(&self, source: &str, destination: &str) -> Result<()> {
        self.transfer("move", source, destination, false)
    }

    /// Moves a node and replaces the node at `destination`, if there is one.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn move_replacing(&self, source: &str, destination: &str) -> Result<()> {
        self.transfer("move", source, destination, true)
    }

    fn transfer(&self, command: &str, source: &str, destination: &str, force: bool) -> Result<()> {
        let params = yson_build::map([
            ("source_path", yson_build::string(source)),
            ("destination_path", yson_build::string(destination)),
            ("recursive", yson_build::boolean(true)),
            ("force", yson_build::boolean(force)),
        ]);
        self.transport.call(
            Method::Post,
            command,
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// Makes a link at `link_path` that points to `target`.
    ///
    /// A link resolves to its target, with the attributes:
    /// `//tmp/latest/@row_count` is that of the target. A `&` after the path
    /// refers to the link itself: `//tmp/latest&/@target_path`.
    ///
    /// Gives an error if `link_path` is there. [`Client::link_replacing`]
    /// points a link to a new target.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn link(&self, target: &str, link_path: &str) -> Result<()> {
        self.link_inner(target, link_path, false)
    }

    /// Points a link to `target`, and replaces the node at `link_path`, if
    /// there is one.
    ///
    /// A publisher writes a version with a date in its name, then points
    /// `//tmp/thing/latest` to it. Readers get the version from before until
    /// this call, and the new version after it.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn link_replacing(&self, target: &str, link_path: &str) -> Result<()> {
        self.link_inner(target, link_path, true)
    }

    fn link_inner(&self, target: &str, link_path: &str, force: bool) -> Result<()> {
        let params = yson_build::map([
            ("target_path", yson_build::string(target)),
            ("link_path", yson_build::string(link_path)),
            ("recursive", yson_build::boolean(true)),
            ("force", yson_build::boolean(force)),
        ]);
        self.transport.call(
            Method::Post,
            "link",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// Gets a lock, or returns an error because a different transaction holds
    /// one.
    ///
    /// A lock is possible only in a transaction, and stays for the life of that
    /// transaction. A refusal names the transaction that holds the lock:
    ///
    /// ```text
    /// Cannot take "exclusive" lock for node //tmp/live since "exclusive" lock
    /// is taken by concurrent transaction 4-dac2-10001-eb1b
    /// ```
    ///
    /// [`Client::lock_waiting`] goes into the queue for the lock and does not
    /// return an error.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if this client is not in a transaction,
    /// or [`ClientError`] if the cluster does not give the lock.
    pub fn lock(&self, path: &str, mode: LockMode) -> Result<Lock> {
        self.lock_inner(path, mode, false)
    }

    /// Goes into the queue for a lock, and waits until the transaction holds
    /// it.
    ///
    /// The cluster answers a waitable lock immediately as `pending`. This
    /// method polls until the lock is `acquired`, and stops after `wait_for`. A
    /// lock can wait with no end, and the cluster does not say so. A
    /// transaction that holds a snapshot lock on the node waits behind itself
    /// in the queue for an exclusive lock.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if this client is not in a transaction
    /// or the wait time ended, or [`ClientError`] if a request fails. A lock
    /// that is in the queue when the wait time ends stays in the queue until
    /// the transaction ends.
    pub fn lock_waiting(&self, path: &str, mode: LockMode, wait_for: Duration) -> Result<Lock> {
        let lock = self.lock_inner(path, mode, true)?;
        let deadline = Instant::now() + wait_for;

        loop {
            let state = self.get(&format!("#{}/@state", lock.id))?;
            if state.as_str() == Some("acquired") {
                return Ok(lock);
            }

            if Instant::now() >= deadline {
                return Err(ClientError::Config(format!(
                    "lock on {path}: still {} after {:.0}s — the locks ahead of it are \
                     still held, which can include a snapshot lock this same \
                     transaction took. It stays queued until this transaction ends.",
                    state.as_str().unwrap_or("queued"),
                    wait_for.as_secs_f64()
                )));
            }
            std::thread::sleep(self.poll_interval);
        }
    }

    fn lock_inner(&self, path: &str, mode: LockMode, waitable: bool) -> Result<Lock> {
        if self.transaction_id().is_none() {
            return Err(ClientError::Config(format!(
                "lock {path}: a lock belongs to a transaction, and this client is not in \
                 one — take it through a Client::start_transaction handle. The cluster \
                 answers this with `A valid master transaction is required`."
            )));
        }

        let params = yson_build::map([
            ("path", yson_build::string(path)),
            ("mode", yson_build::string(mode.as_str())),
            ("waitable", yson_build::boolean(waitable)),
        ]);
        let body = self.transport.call(
            Method::Post,
            "lock",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;

        let envelope = self.parse_envelope(&body, "lock")?;
        let text = |key: &str| -> Result<String> {
            match &self.field_of(&envelope, key)?.node {
                YsonNode::String(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
                other => Err(ClientError::Decode {
                    command: "lock".to_owned(),
                    reason: format!("{key} is not a string: {other:?}"),
                }),
            }
        };

        Ok(Lock {
            id: text("lock_id")?,
            node_id: text("node_id")?,
        })
    }

    /// Reads an attribute of a node, for example `@row_count`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn get(&self, path: &str) -> Result<YsonValue> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.call(
            Method::Get,
            "get",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;
        self.value_field(&body, "value")
    }

    /// The number of rows in a table.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the table does not have
    /// the attribute.
    pub fn row_count(&self, path: &str) -> Result<i64> {
        let value = self.get(&format!("{path}/@row_count"))?;
        value.as_i64().ok_or_else(|| ClientError::Decode {
            command: "get".to_owned(),
            reason: format!("{path}/@row_count is not an integer"),
        })
    }

    // ------------------------------------------------------------- batches

    /// Sends a [`BatchRequest`] in one round trip. It returns a `Result` for each part, in the
    /// sequence of the parts, and each `Err` is a [`ClientError::Cluster`].
    ///
    /// ```no_run
    /// # let client = ytsaurus_client::Client::new("localhost:8000");
    /// let mut batch = ytsaurus_client::BatchRequest::new();
    /// batch.create("map_node", "//tmp/pipeline").exists("//tmp/elsewhere");
    /// let parts = client.execute_batch(&batch)?; // [Ok({node_id=…}), Ok({value=…})]
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The parts run in parallel. The client tries a read-only batch again freely, and a batch that
    /// changes data with a mutation ID. It does not try a batch with a [`BatchRequest::raw`] part
    /// again. Each part gets the bound transaction. The parts above the limit of
    /// [`BatchRequest::with_max_part_size`] go as more requests.
    ///
    /// # Errors
    ///
    /// [`ClientError::Config`] for an empty batch. [`ClientError::BatchInterrupted`] when a split
    /// batch stops after the requests before it ran, with their answers (there is no rollback, and
    /// a second send applies them again). [`ClientError::Decode`] for a malformed answer, and
    /// [`ClientError::Redirected`] on a cross-origin redirect. Other errors are as for each
    /// command. A request that the cluster refuses during its run (a part names an unknown command,
    /// or has tabular output) returns no results, but each part ran. For a request that the cluster
    /// refuses while it parses the parameters, no part ran ([more data](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#batched-commands)).
    pub fn execute_batch(&self, batch: &BatchRequest) -> Result<Vec<Result<YsonValue>>> {
        self.execute_batch_with(batch, None)
    }

    /// As [`Client::execute_batch`], with a [`MutationId`] from the caller.
    ///
    /// If you store the ID, the cluster deduplicates a batch sent again after a
    /// crash, part by part. Part *k* gets the batch ID plus *k*. An all-read
    /// batch gets the ID too, but the ID does not make a send-once batch safe
    /// for a retry in this process ([`Client::raw_command_with`]).
    ///
    /// ```no_run
    /// # use ytsaurus_client::{BatchRequest, Client, MutationId};
    /// # let (client, batch) = (Client::from_env()?, BatchRequest::new());
    /// let id = MutationId::new();
    /// // …persist `id.as_str()` here, before sending…
    /// let made = match client.execute_batch_with(&batch, Some(&id)) {
    ///     Ok(made) => made,
    ///     // After a crash: the cluster answers with what the first send did.
    ///     Err(_) => client.execute_batch_with(&batch, Some(&id.as_retry()))?,
    /// };
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As [`Client::execute_batch`], and [`ClientError::Config`] when more than
    /// one request is necessary for the batch, which one ID cannot cover. A
    /// larger [`BatchRequest::with_max_part_size`] or no ID prevents it.
    pub fn execute_batch_with(
        &self,
        batch: &BatchRequest,
        mutation_id: Option<&MutationId>,
    ) -> Result<Vec<Result<YsonValue>>> {
        if batch.is_empty() {
            return Err(ClientError::Config(
                "an empty batch is not a request worth sending: the cluster \
                 would answer with no results, and reporting that as success \
                 would call a no-op work done"
                    .to_owned(),
            ));
        }

        let max_part_size = batch.max_part_size();
        if mutation_id.is_some() && batch.len() > max_part_size {
            return Err(ClientError::Config(format!(
                "a batch of {} parts is sent as several requests at {max_part_size} \
                 parts each, and one mutation id cannot cover them: the cluster \
                 derives each part's id by incrementing the batch's, so a second \
                 request under the same id would be answered with the first \
                 request's results. Raise with_max_part_size past {}, or send it \
                 without an id.",
                batch.len(),
                batch.len()
            )));
        }

        let repeatable = batch.repeatable();
        let mut results = Vec::with_capacity(batch.len());

        for chunk in batch.parts().chunks(max_part_size) {
            // The parts go in the body as
            // `requests=[{command=…; parameters={…}; input=…}]`, and the answer
            // is `{results=[{output=…}|{error=…}]}`
            // ([reference](https://ytsaurus.tech/docs/en/api/commands#execute_batch)).
            // They do not go in the `X-YT-Parameters` header. The proxy merges
            // the body parameters of a POST with the parameters of the header
            // (`TContext::CaptureParameters`), and
            // `THttpRawBatchRequest::ExecuteBatch` of the C++ client does the
            // same.
            let answered = batch::render_chunk(chunk, batch.concurrency(), self.transaction_id())
                .and_then(|body| {
                    self.transport.call_with(
                        Method::Post,
                        "execute_batch",
                        &yson_build::empty_map(),
                        Payload::Bytes(&body),
                        repeatable,
                        mutation_id,
                    )
                })
                .and_then(|answer| batch::parse_results(&answer, chunk));

            match answered {
                Ok(answers) => results.extend(answers),
                // The cluster applied nothing: there is no prefix to report.
                Err(cause) if results.is_empty() => return Err(cause),
                // The requests before this one ran, thus the error reports
                // their answers.
                Err(cause) => {
                    return Err(ClientError::BatchInterrupted {
                        answered: results,
                        parts: batch.len(),
                        cause: Box::new(cause),
                    });
                }
            }
        }

        Ok(results)
    }

    // ---------------------------------------------------------------- data

    /// Uploads a local file to Cypress and marks it executable.
    ///
    /// Without the `executable` attribute, a node does not start the binary.
    /// Its permission error does not name the attribute.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the client cannot read the file or the upload
    /// fails.
    pub fn upload_worker(&self, local: impl AsRef<std::path::Path>, remote: &str) -> Result<()> {
        let local = local.as_ref();
        let bytes = std::fs::read(local).map_err(|source| ClientError::Io {
            path: local.display().to_string(),
            source,
        })?;

        self.upload_executable(remote, &bytes)
    }

    /// Uploads the **executable of this process** to Cypress, marked
    /// executable.
    ///
    /// For one program that starts the operation and also runs as its job.
    /// [`ytsaurus_job::is_inside_job`] tells the program which of the two it
    /// is.
    ///
    /// The method examines the ELF header first: the executable must be Linux,
    /// x86-64 and statically linked. If it is not (on macOS, or with a
    /// dynamically linked launcher), the alternative is to build the worker
    /// with `scripts/build-worker.sh` and to upload it with
    /// [`Client::upload_worker`].
    ///
    /// [`ytsaurus_job::is_inside_job`]: https://docs.rs/ytsaurus-job/latest/ytsaurus_job/fn.is_inside_job.html
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::NotAWorker`] if the executable of this process
    /// cannot run on a node, or [`ClientError`] if the upload fails.
    pub fn upload_current_exe(&self, remote: &str) -> Result<()> {
        let exe = std::env::current_exe().map_err(|source| ClientError::Io {
            path: "the running executable".to_owned(),
            source,
        })?;

        let bytes = std::fs::read(&exe).map_err(|source| ClientError::Io {
            path: exe.display().to_string(),
            source,
        })?;

        if let Err(reason) = worker::check_worker_binary(&bytes) {
            return Err(ClientError::NotAWorker {
                path: exe.display().to_string(),
                reason,
            });
        }

        self.upload_executable(remote, &bytes)
    }

    /// Uploads a worker, or finds it on the cluster.
    ///
    /// The file cache ([`Client::with_file_cache`]) uses the MD5 of the file as
    /// the key, thus the same binary uploads one time. The hash is the node
    /// name: [`MapSpec::with_local_file_named`] gets [`CachedFile::name`].
    ///
    /// ```no_run
    /// # use ytsaurus_client::MapSpec; let client = ytsaurus_client::Client::from_env()?;
    /// let worker = client.upload_worker_cached("target/.../my_job")?;
    /// let spec = MapSpec::new("./my_job", ["//tmp/in"], ["//tmp/out"])
    ///     .with_local_file_named(&worker.path, &worker.name);
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The worker goes to `//tmp` if the cluster answers `Access denied` to one
    /// of three writes: the cache directory, the staging node in it, or
    /// `put_file_to_cache`. A warning on stderr (a `WARN` event with the
    /// `tracing` feature) names [`Client::with_file_cache`]. Each such launch
    /// sends the binary again and adds a node that does not expire. Read
    /// [`CachedFile::cached`] before you remove [`CachedFile::path`].
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the client cannot read the file or the upload
    /// fails. This includes `Access denied` to other writes than those three.
    pub fn upload_worker_cached(&self, local: impl AsRef<std::path::Path>) -> Result<CachedFile> {
        let local = local.as_ref();
        let bytes = std::fs::read(local).map_err(|source| ClientError::Io {
            path: local.display().to_string(),
            source,
        })?;

        let name = local
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "worker".to_owned());
        let digest = format!("{:x}", md5::compute(&bytes));

        if let Some(path) = self.file_from_cache(&digest)? {
            return Ok(CachedFile {
                path,
                name,
                uploaded: false,
                cached: true,
            });
        }

        let (path, cached) = match self.upload_into_cache(&bytes, &digest)? {
            Cached::At(path) => {
                // The client sets the attribute on the cached path too, because
                // the handover possibly does not keep it.
                self.set_attribute(&path, "executable", yson_build::boolean(true))?;
                (path, true)
            }
            Cached::Refused(denial) => {
                observe::cache_refused(&self.file_cache, &denial);
                (self.upload_uncached(&digest, &bytes)?, false)
            }
        };

        Ok(CachedFile {
            path,
            name,
            uploaded: true,
            cached,
        })
    }

    /// The part of [`Client::upload_worker_cached`] that uses the cache.
    ///
    /// An `Access denied` when the client makes the cache directory, makes the
    /// staging node in it, or calls `put_file_to_cache` comes back as
    /// [`Cached::Refused`]. The function catches no other error. A refusal to a
    /// write of the node that the client made applies to that node, and a
    /// different path gets the same answer.
    fn upload_into_cache(&self, bytes: &[u8], digest: &str) -> Result<Cached> {
        // The client makes the directory here and not in the lookup, thus a
        // lookup operates on a cache that the caller can only read.
        if let Err(denial) = self.create("map_node", &self.file_cache) {
            return refused_or_reported(denial);
        }

        // The staging node is in the cache node. The nonce prevents that two
        // processes with the same binary use, and remove, one staging node.
        let staging = format!("{}/staged_{digest}_{}", self.file_cache, MutationId::new());
        if let Err(denial) = self.create("file", &staging) {
            return refused_or_reported(denial);
        }

        let cached = self
            .write_file_computing_md5(&staging, bytes)
            .and_then(|()| self.set_attribute(&staging, "executable", yson_build::boolean(true)))
            .and_then(|()| self.put_file_to_cache(&staging, digest));

        // The client removes the staging node in the two cases. After a correct
        // upload, the cache possibly moved the node itself, and `remove_tree`
        // accepts that the node is not there. After an error, the cache expiry
        // does not remove the staging node.
        let removed = self.remove_tree(&staging);

        match cached {
            Ok(path) => {
                // The function reports a failed cleanup only when nothing else
                // failed.
                removed?;
                Ok(Cached::At(path))
            }
            // The cache did not accept the handover: the client sends the bytes
            // again to a location that is not in the cache. The function
            // ignores a failed removal, because a cache that does not accept
            // the handover can prevent the cleanup too.
            Err(denial) if denied(&denial, "put_file_to_cache") => Ok(Cached::Refused(denial)),
            Err(failed) => Err(failed),
        }
    }

    /// Uploads the worker to a location that is not in the cache, for a cluster
    /// with a cache that this caller cannot write to.
    ///
    /// Each launch gets a new path (the nonce keeps launchers of one binary
    /// that run at the same time off one node), and the path does not expire.
    /// It is an ordinary `//tmp` node with the ACL of `//tmp` and a name that
    /// is unique but that someone can predict. A co-tenant who can list `//tmp`
    /// can replace the worker before it runs.
    fn upload_uncached(&self, digest: &str, bytes: &[u8]) -> Result<String> {
        let remote = format!(
            "{UNCACHED_UPLOAD_DIR}/ytsaurus_rs_worker_{digest}_{}",
            MutationId::new()
        );
        self.upload_executable(&remote, bytes)?;
        Ok(remote)
    }

    /// Finds a file in the file cache of the cluster by its MD5.
    ///
    /// `None` means that the cache has nothing for that hash. This includes a
    /// cache directory that is not there. The method sends no mutation, thus it
    /// operates on a cache that the caller can only read.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn file_from_cache(&self, md5: &str) -> Result<Option<String>> {
        let params = yson_build::map([
            ("md5", yson_build::string(md5)),
            ("cache_path", yson_build::string(&self.file_cache)),
        ]);
        // The cluster answers a missing `cache_path` as a miss, not as a
        // resolve error.
        let body = self.transport.call(
            Method::Get,
            "get_file_from_cache",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        self.cached_path(&body, "get_file_from_cache")
    }

    /// Gives a file that is in Cypress to the file cache.
    ///
    /// The cluster makes sure that the MD5 of the node is the given one. For
    /// that, the write of the node must use `compute_md5`. Returns the path
    /// where the file is after the call.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn put_file_to_cache(&self, path: &str, md5: &str) -> Result<String> {
        let params = yson_build::map([
            ("path", yson_build::string(path)),
            ("md5", yson_build::string(md5)),
            ("cache_path", yson_build::string(&self.file_cache)),
        ]);
        let body = self.transport.call(
            Method::Post,
            "put_file_to_cache",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
        )?;

        self.cached_path(&body, "put_file_to_cache")?
            .ok_or_else(|| ClientError::Decode {
                command: "put_file_to_cache".to_owned(),
                reason: "the cluster returned no path for the cached file".to_owned(),
            })
    }

    /// Reads the path from a file-cache response.
    ///
    /// These commands answer with a string only, and a miss gives an empty
    /// string. The function also accepts a `{path=…}` envelope.
    fn cached_path(&self, body: &[u8], command: &str) -> Result<Option<String>> {
        let value = self.parse_envelope(body, command)?;
        let value = match &value.node {
            YsonNode::Map(_) => self.field_of(&value, "path")?,
            _ => value,
        };

        match &value.node {
            YsonNode::String(bytes) if !bytes.is_empty() => {
                Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
            }
            YsonNode::String(_) | YsonNode::Entity => Ok(None),
            other => Err(ClientError::Decode {
                command: command.to_owned(),
                reason: format!("the cached path is not a string: {other:?}"),
            }),
        }
    }

    /// Writes `bytes` to `remote` as a file that a node has permission to run.
    fn upload_executable(&self, remote: &str, bytes: &[u8]) -> Result<()> {
        self.create("file", remote)?;
        self.write_file(remote, bytes)?;
        self.set_attribute(remote, "executable", yson_build::boolean(true))
    }

    /// Writes raw bytes to a Cypress file, and replaces its contents.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn write_file(&self, path: &str, contents: &[u8]) -> Result<()> {
        self.write_file_inner(path, contents, false)
    }

    /// As `write_file`, and asks the cluster to record the MD5 of the file.
    /// `put_file_to_cache` then compares with that MD5.
    fn write_file_computing_md5(&self, path: &str, contents: &[u8]) -> Result<()> {
        self.write_file_inner(path, contents, true)
    }

    fn write_file_inner(&self, path: &str, contents: &[u8], compute_md5: bool) -> Result<()> {
        let mut params = yson_build::map([("path", yson_build::string(path))]);
        if compute_md5 {
            yson_build::insert(&mut params, "compute_md5", yson_build::boolean(true));
        }

        self.transport.call(
            Method::Put,
            "write_file",
            &params,
            Payload::Bytes(contents),
            Repeatable::Heavy,
        )?;
        Ok(())
    }

    /// Reads a full Cypress file into memory. [`Client::read_file_streaming`]
    /// moves the same bytes and does not hold them.
    ///
    /// **The client holds a maximum of 512 MiB**, counted in decoded bytes. A
    /// larger file gives an error and is not truncated. For a short time, the
    /// process can hold approximately 1.5× that as the buffer grows ([limits](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#response-size-limits)).
    ///
    /// `path` is a plain node path, for example `//tmp/worker`. The limits of a
    /// rich YPath have no effect. With a `[#0:#10]` range, the client reads the
    /// full file, and the size check then gives an error.
    ///
    /// After the read, the client compares the body length with the
    /// `@uncompressed_data_size` of the node, because a truncated file looks
    /// like a shorter file. The two requests are not atomic: a rewrite at the
    /// same time can make the check fail, or rarely let a truncated body pass.
    /// A [`LockMode::Snapshot`] lock in a transaction pins the file.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, which includes a missing
    /// path (`Error getting basic attributes of user objects`). Returns
    /// [`ClientError::ResponseTooLarge`] for more than 512 MiB: the client does
    /// not try again and does not blame the proxy. Returns
    /// [`ClientError::Decode`] if the client cannot read the size of the node
    /// or the size is different from the length of the body.
    pub fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.call(
            Method::Get,
            "read_file",
            &params,
            Payload::None,
            Repeatable::Heavy,
        )?;

        // The size request comes after the body, thus the size is that of the
        // file when the transfer ended.
        let recorded = self.file_size(path)?;
        if recorded != body.len() as i64 {
            return Err(ClientError::Decode {
                command: "read_file".to_owned(),
                reason: format!(
                    "{path}: the cluster records {recorded} bytes but the response carried {}; \
                     either the stream was cut short — the proxy says so in a trailer this \
                     client cannot read — or the file was rewritten while it was being read",
                    body.len()
                ),
            });
        }

        Ok(body)
    }

    /// The byte count that Cypress records for the content of a file:
    /// `@uncompressed_data_size`, which is the logical length for each
    /// `compression_codec` of the node. The function does not accept an answer
    /// that is not an integer, thus the check in [`Client::read_file`] cannot
    /// stop without a message. The function reports errors as `read_file` and
    /// says that the bytes arrived but that it could not read the size. The
    /// caller did not send a `get`.
    fn file_size(&self, path: &str) -> Result<i64> {
        let size = self
            .get(&format!("{path}/@uncompressed_data_size"))
            .map_err(|error| ClientError::Decode {
                command: "read_file".to_owned(),
                reason: format!(
                    "the file's bytes arrived, but the size they were to be checked \
                     against could not be read: {error}"
                ),
            })?;
        size.as_i64().ok_or_else(|| ClientError::Decode {
            command: "read_file".to_owned(),
            reason: format!(
                "{path}/@uncompressed_data_size is not an integer: {:?}; without it the \
                 response cannot be checked for truncation",
                size.node
            ),
        })
    }

    /// Reads a file as a stream, and does not hold it.
    ///
    /// The bytes that [`Client::read_file`] returns, as a plain `Read`:
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let client = Client::from_env()?;
    /// let mut file = client.read_file_streaming("//tmp/worker")?;
    /// std::io::copy(&mut file, &mut std::fs::File::create("worker")?)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This method does not examine the length, which [`Client::read_file`]
    /// does, and a file that stops in the middle of the stream only ends. A
    /// comparison of [`bytes_read`](ResponseReader::bytes_read) with the
    /// `@uncompressed_data_size` of the node finds that condition (refer to
    /// [`FileReader`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. Errors *during* the read
    /// come from the reader, not from this method.
    pub fn read_file_streaming(&self, path: &str) -> Result<FileReader> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.open(Method::Get, "read_file", &params)?;
        Ok(FileReader::new(body))
    }

    /// Sets an attribute of a node.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn set_attribute(&self, path: &str, name: &str, value: YsonValue) -> Result<()> {
        let encoded =
            ytsaurus_yson::to_vec(&value, YsonFormat::Binary).map_err(|e| ClientError::Encode {
                command: "set".to_owned(),
                reason: format!("could not encode the attribute: {e}"),
            })?;

        let params = yson_build::map([
            ("path", yson_build::string(format!("{path}/@{name}"))),
            ("input_format", yson_build::binary_yson_format()),
        ]);
        self.transport.call(
            Method::Put,
            "set",
            &params,
            Payload::Bytes(&encoded),
            Repeatable::WithMutationId,
        )?;
        Ok(())
    }

    /// Writes rows to a table, and replaces its contents.
    ///
    /// `rows` must be a binary YSON list fragment, which is the same data that
    /// a `ytsaurus-job` worker writes.
    ///
    /// A path with a read selection ([`TablePath::columns`],
    /// [`TablePath::range`], or rich YPath syntax in the string) **gets a local
    /// error**: the cluster ignores the selection and replaces the full table
    /// (refer to [`TablePath`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if the path has a read selection, or
    /// [`ClientError`] if the request fails.
    pub fn write_table(&self, path: impl Into<TablePath>, rows: &[u8]) -> Result<()> {
        self.write_table_with_format(path, rows, &DataFormat::binary_yson())
    }

    /// Writes rows to a table with a shared [`DataFormat`], and replaces its
    /// contents.
    ///
    /// YSON data is a list fragment in the selected representation. Skiff data
    /// is a complete stream that obeys a schema. Direct table I/O must have
    /// one schema only, with named fields that are not system fields.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the client cannot use the format, the data is
    /// not a complete Skiff stream, or the request fails.
    pub fn write_table_with_format(
        &self,
        path: impl Into<TablePath>,
        rows: &[u8],
        format: &DataFormat,
    ) -> Result<()> {
        let path = path.into();
        match format {
            DataFormat::Yson(format) => self.write_yson_table(&path, rows, *format),
            DataFormat::Skiff(format) => self.write_skiff_table_impl(&path, rows, format),
            _ => Err(unsupported_data_format()),
        }
    }

    fn write_yson_table(&self, path: &TablePath, rows: &[u8], format: YsonFormat) -> Result<()> {
        refuse_selection_on_write(path)?;
        let params = yson_build::map([
            ("path", path.to_yson()),
            ("input_format", DataFormat::yson(format).to_yson()),
        ]);
        self.transport.call(
            Method::Put,
            "write_table",
            &params,
            Payload::Bytes(rows),
            Repeatable::Heavy,
        )?;
        Ok(())
    }

    /// Writes a complete Skiff stream to one table, and replaces its contents.
    ///
    /// `format` must have one table schema only. The client sends its named
    /// fields as the `columns` projection of the rich YPath, as the Go SDK
    /// does. With this projection, the proxy maps the positional Skiff tuple to
    /// table columns. The client examines `rows` against that schema before it
    /// makes the request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the format is not a direct-table format, the
    /// stream is incomplete, or the request fails.
    pub fn write_skiff_table(
        &self,
        path: impl Into<TablePath>,
        rows: &[u8],
        format: &SkiffFormat,
    ) -> Result<()> {
        self.write_table_with_format(path, rows, &DataFormat::skiff(format.clone()))
    }

    fn write_skiff_table_impl(
        &self,
        path: &TablePath,
        rows: &[u8],
        format: &SkiffFormat,
    ) -> Result<()> {
        refuse_selection_on_write(path)?;
        // The path comes first, thus the error for a multi-table format says so
        // and is not a tag mismatch in the stream.
        let path_value = skiff_table_path(path, format)?;
        check_complete_skiff_stream(rows, format).map_err(|reason| ClientError::Encode {
            command: "write_table".to_owned(),
            reason: format!("{}: {reason}", path.as_str()),
        })?;

        let params = yson_build::map([("path", path_value), ("input_format", format.to_yson())]);
        self.transport.call(
            Method::Put,
            "write_table",
            &params,
            Payload::Bytes(rows),
            Repeatable::Heavy,
        )?;
        Ok(())
    }

    /// Reads a full table as a binary YSON list fragment.
    ///
    /// Reads the table into memory, which [`Client::read_table_streaming`] does
    /// not. [`TablePath::columns`] and [`TablePath::range`] select on the
    /// cluster:
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, TablePath};
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// # let client = Client::from_env()?;
    /// let head = client.read_table(TablePath::new("//tmp/log").columns(["host"]).range(0..100))?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The client makes sure that the result is a complete list fragment. The
    /// cause is that the proxy reports an error in the middle of a stream in a
    /// trailer that this client cannot read.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the stream is truncated.
    pub fn read_table(&self, path: impl Into<TablePath>) -> Result<Vec<u8>> {
        self.read_table_with_format(path, &DataFormat::binary_yson())
    }

    /// Reads a full table with a shared [`DataFormat`].
    ///
    /// The returned bytes are a YSON list fragment or a complete Skiff stream,
    /// as `format` sets. The client examines the response for truncated records
    /// before it returns the response.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the client cannot use the format, the
    /// response is incomplete, or the request fails.
    pub fn read_table_with_format(
        &self,
        path: impl Into<TablePath>,
        format: &DataFormat,
    ) -> Result<Vec<u8>> {
        let path = path.into();
        match format {
            DataFormat::Yson(format) => self.read_yson_table(&path, *format),
            DataFormat::Skiff(format) => self.read_skiff_table_impl(&path, format),
            _ => Err(unsupported_data_format()),
        }
    }

    fn read_yson_table(&self, path: &TablePath, format: YsonFormat) -> Result<Vec<u8>> {
        refuse_mixed_selection_on_read(path)?;
        let params = yson_build::map([
            ("path", path.to_yson()),
            ("output_format", DataFormat::yson(format).to_yson()),
        ]);
        let body = self.transport.call(
            Method::Get,
            "read_table",
            &params,
            Payload::None,
            Repeatable::Heavy,
        )?;

        check_complete_yson_fragment(&body, format).map_err(|reason| ClientError::Decode {
            command: "read_table".to_owned(),
            reason: format!("{path}: {reason}"),
        })?;

        Ok(body)
    }

    /// Reads one table as a complete Skiff stream.
    ///
    /// `format` must have one table schema only, and its named fields become
    /// the `columns` of the path. The client does not accept a path that also
    /// selects columns, with [`TablePath::columns`] or `{…}` in its string. The
    /// cluster discards the selection of the caller with no message. The client
    /// also does not accept a path string that starts with `<…>`, which this
    /// client cannot parse. Row ranges combine with the columns of the schema,
    /// and the client accepts them.
    ///
    /// The client decodes the response to its end, thus a truncated stream is
    /// an error.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the format is not a direct-table format, if
    /// the response is incomplete, or if the request fails. Also returns it if
    /// the path selects columns (through [`TablePath::columns`] or as `{…}` in
    /// its string), or if the path string starts with an attribute block.
    pub fn read_skiff_table(
        &self,
        path: impl Into<TablePath>,
        format: &SkiffFormat,
    ) -> Result<Vec<u8>> {
        self.read_table_with_format(path, &DataFormat::skiff(format.clone()))
    }

    fn read_skiff_table_impl(&self, path: &TablePath, format: &SkiffFormat) -> Result<Vec<u8>> {
        refuse_mixed_selection_on_read(path)?;
        let params = yson_build::map([
            ("path", skiff_table_path(path, format)?),
            ("output_format", format.to_yson()),
        ]);
        let body = self.transport.call(
            Method::Get,
            "read_table",
            &params,
            Payload::None,
            Repeatable::Heavy,
        )?;

        check_complete_skiff_stream(&body, format).map_err(|reason| ClientError::Decode {
            command: "read_table".to_owned(),
            reason: format!("{path}: {reason}"),
        })?;

        Ok(body)
    }

    /// Writes rows to a table from an iterator: [`Client::write_table`] with
    /// Rust values for rows.
    ///
    /// ```no_run
    /// # let client = ytsaurus_client::Client::from_env()?;
    /// #[derive(serde::Serialize)]
    /// struct Contact<'a> { name: &'a str, email: &'a str, age: i64 }
    ///
    /// client.write_table_rows("//tmp/contacts", (0..100).map(|n| Contact {
    ///     name: "Gordon Freeman",
    ///     email: "gordon@black-mesa.example",
    ///     age: 27 + n,
    /// }))?;
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The client serializes rows one buffer at a time as the connection
    /// accepts them, thus memory stays at one buffer. As `write_table`, it
    /// replaces the table contents and does not accept a read selection.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] for a path with a read selection,
    /// [`ClientError::Decode`] that names a row that it cannot serialize
    /// (the full write then fails), or [`ClientError`] if the request fails.
    pub fn write_table_rows<T, I>(&self, path: impl Into<TablePath>, rows: I) -> Result<()>
    where
        T: serde::Serialize,
        I: IntoIterator<Item = T>,
    {
        let path = path.into();
        refuse_selection_on_write(&path)?;
        let params = yson_build::map([
            ("path", path.to_yson()),
            ("input_format", yson_build::binary_yson_format()),
        ]);

        let mut stream = stream::RowStream::new(rows.into_iter());
        let sent = self
            .transport
            .upload(Method::Put, "write_table", &params, &mut stream);

        // This check comes first: the transport reports an encoding error only
        // as a body that ended early.
        if let Some(reason) = stream.failed {
            return Err(ClientError::Decode {
                command: "write_table".to_owned(),
                reason: format!("{path}: {reason}"),
            });
        }
        sent.map(|_| ())
    }

    /// Reads a full table as typed rows: [`Client::read_table`] with the
    /// decoding done. The rows are owned, and the client reads the full table
    /// first. [`Client::read_table_streaming`] is the streaming alternative.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, TablePath};
    /// # let client = Client::from_env()?;
    /// #[derive(serde::Deserialize)]
    /// struct Contact { name: String, age: i64 }
    ///
    /// for contact in client.read_table_rows::<Contact>("//tmp/contacts")? {
    ///     println!("{} is {}", contact.name, contact.age);
    /// }
    /// // Columns `T` does not name are ignored, after crossing the wire; these
    /// // select two columns of the first hundred rows on the cluster instead.
    /// let path = TablePath::new("//tmp/contacts").columns(["name", "age"]).range(0..100);
    /// let some: Vec<Contact> = client.read_table_rows(path)?;
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, the stream is truncated,
    /// or a row does not agree with `T`.
    pub fn read_table_rows<T: serde::de::DeserializeOwned>(
        &self,
        path: impl Into<TablePath>,
    ) -> Result<Vec<T>> {
        let path = path.into();
        decode_rows(&self.read_table(&path)?, &path.to_string())
    }

    /// Reads a node, or an attribute, into a Rust type.
    ///
    /// [`Client::get`] returns a [`YsonValue`], and this method deserializes
    /// into `T`. The decoder ignores attributes that `T` does not name:
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # let client = Client::from_env()?;
    /// #[derive(serde::Deserialize)]
    /// struct Cluster {
    ///     #[serde(rename = "type")]
    ///     node_type: String,
    ///     creation_time: String,
    ///     account: String,
    /// }
    ///
    /// let root: Cluster = client.get_as("//@")?;
    /// println!("the cluster was created at {}", root.creation_time);
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the answer does not
    /// agree with `T`.
    pub fn get_as<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let params = yson_build::map([("path", yson_build::string(path))]);
        let body = self.transport.call(
            Method::Get,
            "get",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        // The client decodes directly from the response in one pass, not
        // through the `YsonValue` tree of `get`.
        let envelope: Envelope<T> =
            from_slice(&body, YsonFormat::Text).map_err(|e| ClientError::Decode {
                command: "get".to_owned(),
                reason: format!(
                    "{path}: the answer does not fit the type asked for: {e}; body was {}",
                    crate::error::truncate(&String::from_utf8_lossy(&body), 200)
                ),
            })?;

        Ok(envelope.value)
    }

    /// Reads a table as a stream, and does not hold it.
    ///
    /// The binary YSON list fragment of [`Client::read_table`], as it arrives.
    /// A job reads the same on fd 0, thus one decoder reads the two.
    ///
    /// ```no_run
    /// # let client = ytsaurus_client::Client::from_env()?;
    /// let mut reader = ytsaurus_job::JobReader::binary(client.read_table_streaming("//tmp/big")?);
    /// let mut rows = 0_u64;
    /// while let Some(event) = reader.next_event()? {
    ///     if matches!(event, ytsaurus_job::Event::Row(_)) {
    ///         rows += 1;
    ///     }
    /// }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// A fragment that stops early has a record that does not parse, thus the
    /// decoder gives an error on it (refer to [`TableReader`]). The path can
    /// have [`TablePath::columns`] and [`TablePath::range`].
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. Errors *during* the read
    /// come from the reader, not from this method.
    pub fn read_table_streaming(&self, path: impl Into<TablePath>) -> Result<TableReader> {
        let path = path.into();
        refuse_mixed_selection_on_read(&path)?;
        let params = yson_build::map([
            ("path", path.to_yson()),
            ("output_format", yson_build::binary_yson_format()),
        ]);
        let body = self.transport.open(Method::Get, "read_table", &params)?;
        Ok(TableReader::new(body))
    }

    /// Writes a table from a stream, and does not hold it.
    ///
    /// `rows` is a `Read` of a binary YSON list fragment, and the client sends
    /// the data as it reads the data.
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let client = Client::from_env()?;
    /// client.create("table", "//tmp/big")?;
    /// client.write_table_streaming("//tmp/big", std::fs::File::open("rows.yson")?)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The client makes one attempt, because it cannot send a consumed reader
    /// again. A transaction makes such a write safe when it fails.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if the path has a read selection (refer
    /// to [`Client::write_table`]), or [`ClientError`] if the request fails.
    /// This includes an error from the read of `rows` itself.
    pub fn write_table_streaming(
        &self,
        path: impl Into<TablePath>,
        mut rows: impl std::io::Read,
    ) -> Result<()> {
        let path = path.into();
        refuse_selection_on_write(&path)?;
        let params = yson_build::map([
            ("path", path.to_yson()),
            ("input_format", yson_build::binary_yson_format()),
        ]);
        self.transport
            .upload(Method::Put, "write_table", &params, &mut rows)?;
        Ok(())
    }

    // ---------------------------------------------------------- operations

    /// Starts a map operation and returns its ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_map(&self, spec: &MapSpec) -> Result<String> {
        refuse_skiff_table_mismatch(spec.skiff_table_mismatch())?;
        self.start_operation(OperationType::Map, &spec.to_yson())
    }

    /// Starts a MapReduce operation and returns its ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_map_reduce(&self, spec: &MapReduceSpec) -> Result<String> {
        refuse_skiff_table_mismatch(spec.skiff_table_mismatch())?;
        self.start_operation(OperationType::MapReduce, &spec.to_yson())
    }

    /// Starts a reduce operation on sorted input and returns its ID.
    ///
    /// The sort columns of the input tables must start with the `reduce_by` of
    /// the specification. If they do not, the cluster does not accept the
    /// operation. [`Client::start_sort`] sorts the tables.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_reduce(&self, spec: &ReduceSpec) -> Result<String> {
        refuse_skiff_table_mismatch(spec.skiff_table_mismatch())?;
        self.start_operation(OperationType::Reduce, &spec.to_yson())
    }

    /// Starts a sort operation and returns its ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_sort(&self, spec: &SortSpec) -> Result<String> {
        self.start_operation(OperationType::Sort, &spec.to_yson())
    }

    /// Starts a vanilla operation and returns its ID.
    ///
    /// A vanilla operation has jobs with no input tables.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if two tasks have the same name, and
    /// [`ClientError`] if the request fails.
    pub fn start_vanilla(&self, spec: &VanillaSpec) -> Result<String> {
        // The specification has the tasks by name as the key. Thus the cluster
        // runs only one of two tasks with the same name and gives no message.
        if let Some(name) = spec.duplicate_task() {
            return Err(ClientError::Config(format!(
                "two vanilla tasks are both called {name:?}; a spec keys its tasks \
                 by name, so the second would replace the first and its jobs would \
                 never run"
            )));
        }

        refuse_skiff_table_mismatch(spec.skiff_table_mismatch())?;
        self.start_operation(OperationType::Vanilla, &spec.to_yson())
    }

    /// Starts a merge operation and returns its ID.
    ///
    /// A [`MergeMode::Sorted`] merge without [`MergeSpec::with_merge_by`] gets
    /// its key from the sort columns of the inputs, and the output has the same
    /// sort columns. A merge by a smaller number of them must name the columns.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. This includes inputs of a
    /// sorted merge that are not sorted, which only the cluster can find.
    pub fn start_merge(&self, spec: &MergeSpec) -> Result<String> {
        self.start_operation(OperationType::Merge, &spec.to_yson())
    }

    /// Starts an erase operation and returns its ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_erase(&self, spec: &EraseSpec) -> Result<String> {
        self.start_operation(OperationType::Erase, &spec.to_yson())
    }

    /// Starts a remote-copy operation and returns its ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_remote_copy(&self, spec: &RemoteCopySpec) -> Result<String> {
        self.start_operation(OperationType::RemoteCopy, &spec.to_yson())
    }

    /// Starts an operation from a specification that you make by hand.
    ///
    /// This is the alternative for each item that [`MapSpec`] and
    /// [`MapReduceSpec`] have no model of. [`yson_build`] builds the
    /// specification.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_operation(&self, kind: OperationType, spec: &YsonValue) -> Result<String> {
        self.start_operation_inner(kind, spec, None)
    }

    /// Starts an operation with a mutation ID that you control.
    ///
    /// `start_operation` tries again with its own [`MutationId`]. If you store
    /// this ID, the same call after a crash returns the operation that started
    /// before. The cluster keeps a mutation ID for five to ten minutes.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn start_operation_with(
        &self,
        kind: OperationType,
        spec: &YsonValue,
        mutation_id: &MutationId,
    ) -> Result<String> {
        self.start_operation_inner(kind, spec, Some(mutation_id))
    }

    fn start_operation_inner(
        &self,
        kind: OperationType,
        spec: &YsonValue,
        mutation_id: Option<&MutationId>,
    ) -> Result<String> {
        let params = yson_build::map([
            ("operation_type", yson_build::string(kind.as_str())),
            ("spec", spec.clone()),
        ]);
        let body = self.transport.call_with(
            Method::Post,
            "start_operation",
            &params,
            Payload::None,
            Repeatable::WithMutationId,
            mutation_id,
        )?;

        let value = self.value_field(&body, "operation_id")?;
        match &value.node {
            YsonNode::String(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
            other => Err(ClientError::Decode {
                command: "start_operation".to_owned(),
                reason: format!("operation_id is not a string: {other:?}"),
            }),
        }
    }

    /// Stops an operation that is in progress.
    ///
    /// `reason` goes into the error document of the operation, below the
    /// `Operation aborted by user request` of the cluster. When this method
    /// returns, the operation is `aborted`.
    ///
    /// **Not idempotent, which [`Transaction::abort`] is**: the scheduler
    /// releases the operation when it accepts the first abort, and answers a
    /// second abort with `No such operation`. An abort of an operation that
    /// finished by itself is possible for a short time. **The client sends the
    /// abort one time and does not try again**: the mutation cache of the
    /// master does not cover scheduler commands. Thus after a transport error,
    /// the caller cannot know if the abort arrived.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. This includes a scheduler
    /// that does not have the operation.
    pub fn abort_operation(&self, id: &str, reason: Option<&str>) -> Result<()> {
        let mut params = yson_build::map([("operation_id", yson_build::string(id))]);
        if let Some(reason) = reason {
            yson_build::insert(&mut params, "abort_message", yson_build::string(reason));
        }

        self.transport.call(
            Method::Post,
            "abort_operation",
            &params,
            Payload::None,
            // Not `WithMutationId`: an ID sent again goes to the scheduler, not
            // to the cache of the master, and the answer is
            // `No such operation`.
            Repeatable::Never,
        )?;
        Ok(())
    }

    /// Suspends an operation that is in progress.
    ///
    /// The scheduler schedules no new jobs. The jobs in progress continue,
    /// unless `abort_running_jobs` is set. In that case the operation does
    /// their work again after [`Client::resume_operation`].
    ///
    /// **Suspension is not a state**: [`Client::operation_state`] continues to
    /// say `running`, and [`Client::operation_suspended`] reads the different
    /// attribute. The call is idempotent while the scheduler has the operation,
    /// thus the client tries it again.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. This includes a scheduler
    /// that does not have the operation.
    pub fn suspend_operation(&self, id: &str, abort_running_jobs: bool) -> Result<()> {
        let params = yson_build::map([
            ("operation_id", yson_build::string(id)),
            (
                "abort_running_jobs",
                yson_build::boolean(abort_running_jobs),
            ),
        ]);
        self.transport.call(
            Method::Post,
            "suspend_operation",
            &params,
            Payload::None,
            // The call changes data, but the scheduler accepts a second
            // suspend, thus a retry is safe.
            Repeatable::Freely,
        )?;
        Ok(())
    }

    /// Lets a suspended operation run again.
    ///
    /// **The client sends this one time and does not try again**: an operation
    /// that is not suspended answers code 201,
    /// `Operation is in "running" state`. Thus a retry reports a correct resume
    /// as an error.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. This includes an operation
    /// that was not suspended.
    pub fn resume_operation(&self, id: &str) -> Result<()> {
        let params = yson_build::map([("operation_id", yson_build::string(id))]);
        self.transport.call(
            Method::Post,
            "resume_operation",
            &params,
            Payload::None,
            Repeatable::Never,
        )?;
        Ok(())
    }

    /// Finishes an operation early, and keeps its output.
    ///
    /// The cluster publishes the output, which [`Client::abort_operation`] does
    /// not do: the operation ends as `completed` and
    /// [`Client::wait_for_operation`] returns `Ok`. **The client sends this one
    /// time and does not try again**: the answer to a second one is
    /// `No such operation`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. This includes a scheduler
    /// that does not have the operation.
    pub fn complete_operation(&self, id: &str) -> Result<()> {
        let params = yson_build::map([("operation_id", yson_build::string(id))]);
        self.transport.call(
            Method::Post,
            "complete_operation",
            &params,
            Payload::None,
            Repeatable::Never,
        )?;
        Ok(())
    }

    /// Changes the scheduling parameters of an operation that is in progress.
    ///
    /// The parameters are in [`OperationParameters`].
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, OperationParameters};
    /// # let client = Client::from_env()?;
    /// # let id = String::new();
    /// client.update_operation_parameters(
    ///     &id,
    ///     &OperationParameters::new().with_pool("interactive").with_weight(2.0),
    /// )?;
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The client tries this call again, because it assigns and does not
    /// increment. If the operation ends before a retry, the answer to the retry
    /// is `No such operation`. This method then returns an error for an update
    /// that the cluster applied.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if `parameters` changes nothing (the
    /// cluster accepts an empty update and does nothing), and [`ClientError`]
    /// if the request fails.
    pub fn update_operation_parameters(
        &self,
        id: &str,
        parameters: &OperationParameters,
    ) -> Result<()> {
        if parameters.is_empty() {
            return Err(ClientError::Config(
                "update_operation_parameters was given nothing to change; the \
                 cluster answers 200 and does nothing, so this is refused here \
                 instead"
                    .to_owned(),
            ));
        }

        let params = yson_build::map([
            ("operation_id", yson_build::string(id)),
            ("parameters", parameters.to_yson()),
        ]);
        self.transport.call(
            Method::Post,
            "update_operation_parameters",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;
        Ok(())
    }

    /// Lists the operations that the cluster knows.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, OperationFilter};
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// # let client = Client::from_env()?;
    /// let mine = client.list_operations(
    ///     &OperationFilter::new().with_user("robot-loader").with_state("running"),
    /// )?;
    ///
    /// for operation in &mine.operations {
    ///     println!("{} {} {}", operation.id, operation.kind, operation.state);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Operations from before are only in the operations archive.
    /// [`OperationFilter::with_archive`] asks for the archive, and a local
    /// cluster does not have one.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the client cannot decode
    /// the response.
    pub fn list_operations(&self, filter: &OperationFilter) -> Result<OperationList> {
        let body = self.transport.call(
            Method::Get,
            "list_operations",
            &filter.to_yson(),
            Payload::None,
            Repeatable::Freely,
        )?;

        // There is no one-key envelope: the answer is `operations` and
        // counters.
        operation::parse_operations(&self.parse_envelope(&body, "list_operations")?)
    }

    /// The event log of an operation.
    ///
    /// **Empty, not an error, on a cluster with no operations archive.**
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the client cannot decode
    /// the response.
    pub fn list_operation_events(&self, id: &str) -> Result<Vec<OperationEvent>> {
        let params = yson_build::map([("operation_id", yson_build::string(id))]);
        let body = self.transport.call(
            Method::Get,
            "list_operation_events",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        // A list only, with no envelope. `operation::parse_events` accepts an
        // envelope too.
        operation::parse_events(&self.parse_envelope(&body, "list_operation_events")?)
    }

    /// A handle on an operation that is in progress.
    ///
    /// As `AttachOperation` of C++ and `Track(id)` of Go. The method sends
    /// nothing, thus it cannot fail. The first command through the handle finds
    /// if there is such an operation.
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let client = Client::from_env()?;
    /// // A supervisor restarts and picks up where it left off.
    /// let op = client.attach_operation(std::fs::read_to_string("run.id")?);
    /// op.wait()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// **The method trims the ID**, thus an ID read from a file that `echo`
    /// wrote is correct.
    #[must_use]
    pub fn attach_operation(&self, id: impl Into<String>) -> Operation {
        let mut id = id.into();
        if id.trim().len() != id.len() {
            id = id.trim().to_owned();
        }
        Operation::new(self.clone(), id)
    }

    /// The full document that the cluster keeps about an operation.
    ///
    /// `attributes` names the attributes to get, for example `state`,
    /// `progress`, `result`, `runtime_parameters` or `spec`. **An empty slice
    /// asks for all attributes**, which is large: 119 KB for a trivial vanilla
    /// operation.
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// # let client = Client::from_env()?;
    /// # let id = String::new();
    /// let doc = client.get_operation(&id, &["state", "start_time", "suspended"])?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the client cannot decode
    /// the answer.
    pub fn get_operation(&self, id: &str, attributes: &[&str]) -> Result<YsonValue> {
        self.get_operation_inner(
            yson_build::map([("operation_id", yson_build::string(id))]),
            attributes,
        )
    }

    /// The same, for an operation found by the alias from its specification.
    ///
    /// The `alias` field of the specification sets an alias, which must start
    /// with `*`, for example `*nightly-load`. The cluster resolves it from the
    /// data of the scheduler, then from the operations archive. Thus the alias
    /// of an operation that finished long before resolves only where there is
    /// an archive. The client sends `include_runtime`, without which the
    /// cluster does not accept the lookup.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, which includes an alias
    /// that no operation has, or if the client cannot decode the answer.
    pub fn get_operation_by_alias(&self, alias: &str, attributes: &[&str]) -> Result<YsonValue> {
        self.get_operation_inner(
            yson_build::map([
                ("operation_alias", yson_build::string(alias)),
                ("include_runtime", yson_build::boolean(true)),
            ]),
            attributes,
        )
    }

    fn get_operation_inner(&self, params: YsonValue, attributes: &[&str]) -> Result<YsonValue> {
        let body = self.get_operation_body(params, attributes)?;
        self.parse_envelope(&body, "get_operation")
    }

    /// The bytes of a `get_operation` answer, before the client parses them.
    ///
    /// This is its own function for [`Client::operation_error`], which reports
    /// the raw body when the client cannot parse it.
    fn get_operation_body(&self, mut params: YsonValue, attributes: &[&str]) -> Result<Vec<u8>> {
        // The client omits the key and does not send it empty: `attributes=[]`
        // asks for nothing.
        if !attributes.is_empty() {
            yson_build::insert(
                &mut params,
                "attributes",
                yson_build::list(attributes.iter().map(yson_build::string)),
            );
        }

        self.transport.call(
            Method::Get,
            "get_operation",
            &params,
            Payload::None,
            Repeatable::Freely,
        )
    }

    /// Gets the state of an operation at this time, for example `running` or
    /// `completed`.
    ///
    /// **A suspended operation continues to report `running`.**
    /// [`Client::operation_suspended`] gives the suspension, and
    /// [`Client::operation_status`] gives the two in one request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn operation_state(&self, id: &str) -> Result<String> {
        operation::state_of(&self.get_operation(id, &["state"])?)
    }

    /// Returns `true` if an operation is suspended.
    ///
    /// [`Client::operation_state`] says `running` for a suspended operation
    /// too. A document without the attribute, as from the operations archive,
    /// means not suspended.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, or if the attribute is
    /// there and is not a boolean.
    pub fn operation_suspended(&self, id: &str) -> Result<bool> {
        operation::suspended_of(&self.get_operation(id, &["suspended"])?)
    }

    /// The state of an operation and if it is suspended, in one request.
    ///
    /// ```no_run
    /// # use ytsaurus_client::Client;
    /// # fn main() -> Result<(), ytsaurus_client::ClientError> {
    /// # let client = Client::from_env()?;
    /// # let id = String::new();
    /// let status = client.operation_status(&id)?;
    /// if status.suspended {
    ///     println!("paused — it will sit at {} until it is resumed", status.state);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the client cannot decode
    /// the answer.
    pub fn operation_status(&self, id: &str) -> Result<OperationStatus> {
        let document = self.get_operation(id, &["state", "suspended"])?;
        Ok(OperationStatus {
            state: operation::state_of(&document)?,
            suspended: operation::suspended_of(&document)?,
        })
    }

    /// The custom statistics that the jobs of an operation reported.
    ///
    /// The `custom` subtree of the job statistics. Its keys are the names that
    /// the jobs used, and each leaf is an aggregate (`sum`, `count`, `min`,
    /// `max`) across the jobs. It is empty if no job reported a statistic.
    /// [`Client::statistic_sum`] reads one total.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn custom_statistics(&self, operation_id: &str) -> Result<YsonValue> {
        let all = self.job_statistics(operation_id)?;
        Ok(jobs::field(&all, "custom").cloned().unwrap_or(YsonValue {
            attributes: None,
            node: YsonNode::Map(std::collections::BTreeMap::new()),
        }))
    }

    /// All the data that the scheduler recorded about the jobs of an operation.
    ///
    /// The full `job_statistics` tree, with the custom and the built-in
    /// statistics. [`Client::job_statistic_sum`] reads one number.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn job_statistics(&self, operation_id: &str) -> Result<YsonValue> {
        Ok(operation::statistics_of(
            &self.get_operation(operation_id, &["progress"])?,
        ))
    }

    /// The total of one **built-in** job statistic, for example `time/exec`.
    ///
    /// Built-in statistics nest by path component, with `$$` as the state
    /// separator. Custom statistics keep the slash in one key, with `$`. The
    /// method accepts the two separators:
    ///
    /// ```text
    /// custom:    {"rows/rejected" = {"$"  = {completed = {map = {sum=3}}}}}
    /// built-in:  {time = {exec    = {"$$" = {completed = {map = {sum=744}}}}}}
    /// ```
    ///
    /// The total is for `completed` jobs of all job types, as in
    /// [`Client::statistic_sum`]. The result is `None`, not zero, when the
    /// cluster reports nothing at the path (a local cluster has no
    /// `user_job/cpu`).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn job_statistic_sum(&self, operation_id: &str, path: &str) -> Result<Option<i64>> {
        let statistics = self.job_statistics(operation_id)?;

        let mut node = &statistics;
        for component in path.split('/') {
            match jobs::field(node, component) {
                Some(next) => node = next,
                None => return Ok(None),
            }
        }
        Ok(completed_total(node))
    }

    /// The total of one custom statistic for the completed jobs of an
    /// operation.
    ///
    /// `name` is the same name that the job used, with the slashes
    /// (`rows/rejected`). Only `completed` jobs count, because the replacement
    /// of an aborted job does its work again. The total is the sum of all job
    /// types. The result is `None`, not zero, if no job reported the name.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn statistic_sum(&self, operation_id: &str, name: &str) -> Result<Option<i64>> {
        let statistics = self.custom_statistics(operation_id)?;
        Ok(jobs::field(&statistics, name).and_then(completed_total))
    }

    /// Polls until the operation gets to a terminal state.
    ///
    /// Prints a progress line to stderr when the state changes. A suspended
    /// operation waits until something resumes it, and the progress line says
    /// that it is suspended.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::OperationFailed`] if the operation ends as a
    /// state other than `completed`, or [`ClientError`] if a poll request
    /// fails. Unless [`Client::with_job_diagnostics`] disabled the report, the
    /// error has the first small number of failed jobs and the end of their
    /// stderr:
    ///
    /// ```text
    /// operation 1ba94195-… finished as failed: Failed jobs limit exceeded: Process terminated by signal 6
    ///   job 24c164af-… on localhost:24403: User job failed: Process terminated by signal 6
    ///   stderr:
    ///     thread 'main' panicked at crates/ytsaurus-job/examples/boom.rs:37:17:
    /// ```
    pub fn wait_for_operation(&self, id: &str) -> Result<()> {
        let started = Instant::now();
        let mut last_reported = String::new();

        loop {
            // The two attributes come in one request: the state alone says
            // `running` for a suspended operation.
            let OperationStatus { state, suspended } = self.operation_status(id)?;

            let reported = if suspended {
                format!("{state}, suspended")
            } else {
                state.clone()
            };
            if reported != last_reported {
                eprintln!(
                    "operation {id}: {reported} ({:.0}s)",
                    started.elapsed().as_secs_f64()
                );
                last_reported = reported;
            }

            match state.as_str() {
                "completed" => return Ok(()),
                "failed" | "aborted" => {
                    // The diagnostics are best-effort and the client sends them
                    // one time: on a cluster with problems, the default backoff
                    // delays an error that is known.
                    let quick = self.without_retries();
                    return Err(ClientError::OperationFailed {
                        id: id.to_owned(),
                        state,
                        error: quick.operation_error(id),
                        jobs: quick.failed_jobs(id),
                    });
                }
                _ => std::thread::sleep(self.poll_interval),
            }
        }
    }

    /// The cause of the end state of an operation, in the words of the cluster.
    ///
    /// `None` for an operation that completed or did not finish. This is the
    /// text that [`ClientError::OperationFailed`] has, with the `reason` given
    /// to [`Client::abort_operation`]. The text is the outer message plus the
    /// innermost message, because the outer message is only a category.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the client cannot find the operation, or
    /// cannot decode its answer.
    pub fn operation_result_error(&self, id: &str) -> Result<Option<String>> {
        // Through `get_operation`, not Cypress: on some clusters, an operation
        // is not a node in //sys/operations.
        Ok(operation::result_error_of(
            &self.get_operation(id, &["result"])?,
        ))
    }

    /// Gets the error document of a failed operation, best-effort.
    ///
    /// Uses the flattened message if possible, and the raw body if not. Ignores
    /// errors: it runs while the client builds
    /// [`ClientError::OperationFailed`], and it must not replace that error.
    fn operation_error(&self, id: &str) -> Option<String> {
        // The raw body, thus the function can report a body that does not parse
        // at all.
        let body = self
            .get_operation_body(
                yson_build::map([("operation_id", yson_build::string(id))]),
                &["result"],
            )
            .ok()?;

        let summary = self
            .parse_envelope(&body, "get_operation")
            .ok()
            .and_then(|document| {
                jobs::field(&document, "result")
                    .and_then(|result| jobs::error_summary(jobs::field(result, "error")?))
            });

        summary.or_else(|| Some(crate::error::truncate(&String::from_utf8_lossy(&body), 600)))
    }

    // ---------------------------------------------------------------- jobs

    /// Lists the jobs of an operation.
    ///
    /// `state` is a filter by job state (`failed`, `completed`, `running`, …),
    /// and `limit` is the maximum number of jobs in the answer.
    ///
    /// `list_jobs` can put a heavy load on a cluster. The YTsaurus
    /// documentation tells users not to make it a part of a workflow without
    /// the approval of an administrator.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails or the response is not the
    /// documented `{jobs=[…]}`.
    pub fn list_jobs(
        &self,
        operation_id: &str,
        state: Option<&str>,
        limit: u32,
    ) -> Result<Vec<JobInfo>> {
        let mut params = yson_build::map([
            ("operation_id", yson_build::string(operation_id)),
            ("limit", yson_build::int(i64::from(limit))),
        ]);
        if let Some(state) = state {
            yson_build::insert(&mut params, "state", yson_build::string(state));
        }

        let body = self.transport.call(
            Method::Get,
            "list_jobs",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        let envelope = self.parse_envelope(&body, "list_jobs")?;
        Ok(jobs::parse_jobs(&self.field_of(&envelope, "jobs")?))
    }

    /// Gets one job of an operation.
    ///
    /// The [`JobInfo`] that [`Client::list_jobs`] reports for the job, by ID.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails, or if the answer names no
    /// job, which is the answer for an unknown job ID.
    pub fn get_job(&self, operation_id: &str, job_id: &str) -> Result<JobInfo> {
        let params = yson_build::map([
            ("operation_id", yson_build::string(operation_id)),
            ("job_id", yson_build::string(job_id)),
        ]);
        let body = self.transport.call(
            Method::Get,
            "get_job",
            &params,
            Payload::None,
            Repeatable::Freely,
        )?;

        let document = self.parse_envelope(&body, "get_job")?;
        jobs::parse_job(&document).ok_or_else(|| ClientError::Decode {
            command: "get_job".to_owned(),
            reason: "the answer names no job".to_owned(),
        })
    }

    /// Returns the input of a job as a stream.
    ///
    /// The rows that the cluster gave to that job, in the format that its
    /// specification set. This is a heavy command, and the answer is a stream.
    ///
    /// **A job with no input, for example a vanilla job, gives no answer**: the
    /// request waits and gets no byte.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails. Errors *during* the read
    /// come from the reader, for the cause that [`ResponseReader`] gives.
    pub fn get_job_input(&self, operation_id: &str, job_id: &str) -> Result<ResponseReader> {
        let params = yson_build::map([
            ("operation_id", yson_build::string(operation_id)),
            ("job_id", yson_build::string(job_id)),
        ]);
        let body = self.transport.open(Method::Get, "get_job_input", &params)?;
        Ok(ResponseReader::new(body))
    }

    /// Gets the data that a job wrote to stderr.
    ///
    /// Raw bytes, which are not always UTF-8. Empty if the cluster saved
    /// nothing. The cluster keeps stderr for completed jobs and for failed
    /// jobs. This is a heavy command.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request fails.
    pub fn get_job_stderr(&self, operation_id: &str, job_id: &str) -> Result<Vec<u8>> {
        let params = yson_build::map([
            ("operation_id", yson_build::string(operation_id)),
            ("job_id", yson_build::string(job_id)),
        ]);
        self.transport.call(
            Method::Get,
            "get_job_stderr",
            &params,
            Payload::None,
            Repeatable::Heavy,
        )
    }

    /// A best-effort report of the cause of the failed jobs of an operation.
    ///
    /// Each step can fail with no message, thus the error that the client
    /// reports stays.
    fn failed_jobs(&self, operation_id: &str) -> Vec<JobFailure> {
        if !self.job_diagnostics {
            return Vec::new();
        }

        self.list_jobs(operation_id, Some("failed"), REPORTED_JOBS)
            .unwrap_or_default()
            .iter()
            .take(REPORTED_JOBS as usize)
            .map(|job| JobFailure {
                id: job.id.clone(),
                address: job.address.clone(),
                error: job.error.clone(),
                stderr: self.stderr_excerpt(operation_id, job),
            })
            .collect()
    }

    /// The end of the stderr of a job, with a limit on its length and a lossy
    /// decoding.
    ///
    /// Asks when `stderr_size` is zero too, because that value is only a hint.
    fn stderr_excerpt(&self, operation_id: &str, job: &JobInfo) -> Option<String> {
        let raw = self.get_job_stderr(operation_id, &job.id).ok()?;
        if raw.is_empty() {
            return None;
        }
        Some(crate::error::tail(
            &String::from_utf8_lossy(&raw),
            STDERR_EXCERPT,
        ))
    }

    // ------------------------------------------------------------------ raw

    /// Sends a command that this crate has no method for. Returns the answer.
    ///
    /// `params` is the `X-YT-Parameters` dict from [`yson_build`], and
    /// `payload` is the optional request body. Returns the response body as
    /// sent: most commands answer a one-key dict, `{key=…}`, in text YSON.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, Method, yson_build};
    /// # let client = Client::from_env()?;
    /// let params = yson_build::empty_map(); // not modelled; takes no parameters
    /// let body = client.raw_command(Method::Get, "get_supported_features", &params, None)?;
    /// println!("{}", String::from_utf8_lossy(&body));
    /// # Ok::<(), ytsaurus_client::ClientError>(())
    /// ```
    ///
    /// The token, timeout, TLS, the `X-YT-Error` check ([`ClientError::Cluster`])
    /// and the client transaction apply (not to a scheduler command or one with
    /// its own transaction). [`Method`] gives the rule for the verb. **The client
    /// sends it one time, to the configured address** ([`Repeatable::Never`]).
    /// Heavy commands use [`Repeatable::Heavy`] in [`Client::raw_command_with`].
    ///
    /// # Errors
    ///
    /// [`ClientError::Config`] if `command` is not a bare name, `params` is not
    /// a dict, or [`Method::Get`] has a body. Other errors: as each command.
    pub fn raw_command(
        &self,
        method: Method,
        command: &str,
        params: &YsonValue,
        payload: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        self.raw_command_with(method, command, params, payload, Repeatable::Never, None)
    }

    /// As [`Client::raw_command`], with the rule for a retry of the command.
    ///
    /// The rule comes from the declaration of the command in the registry of
    /// the cluster. [`Repeatable::Freely`] is for a read.
    /// [`Repeatable::WithMutationId`] is for a light mutation that the mutation
    /// cache of the master covers. [`Repeatable::Heavy`] is for table or file
    /// data, and also sends the command to a heavy proxy. [`Repeatable::Never`]
    /// is for other commands.
    ///
    /// The cache of the master does not cover scheduler commands (verified for
    /// `abort_operation`). `Never` is the safe value when the rule is not
    /// known.
    ///
    /// The client sends `mutation_id`, if given, for each value of
    /// `repeatable`. `repeatable` decides if the client can send this call
    /// again. The ID decides if a call after the process starts again is the
    /// same mutation (refer to [`MutationId`]).
    ///
    /// # Errors
    ///
    /// As [`Client::raw_command`].
    pub fn raw_command_with(
        &self,
        method: Method,
        command: &str,
        params: &YsonValue,
        payload: Option<&[u8]>,
        repeatable: Repeatable,
        mutation_id: Option<&MutationId>,
    ) -> Result<Vec<u8>> {
        check_command_name(command)?;
        refuse_non_dict_parameters(command, params)?;
        refuse_body_on_get(method, command, payload.is_some())?;

        let payload = match payload {
            Some(bytes) => Payload::Bytes(bytes),
            None => Payload::None,
        };

        self.transport
            .call_with(method, command, params, payload, repeatable, mutation_id)
    }

    /// Sends a command that this crate has no method for and returns its
    /// response **not read**. This is for a command of which the answer is the
    /// data.
    ///
    /// ```no_run
    /// # use ytsaurus_client::{Client, Method, yson_build};
    /// # let client = Client::from_env()?;
    /// // What `Client::read_file_streaming` sends; any command goes the same way.
    /// let params = yson_build::map([("path", yson_build::string("//tmp/worker"))]);
    /// let mut file = client.raw_command_streaming(Method::Get, "read_file", &params)?;
    /// std::io::copy(&mut file, &mut std::fs::File::create("worker")?)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// The command is [`Repeatable::Heavy`]: the client sends it one time, to a
    /// heavy proxy, with no request body ([`Client::raw_command_upload`] sends
    /// a body). The request timeout does not apply to the transfer (refer to
    /// [`Client::with_timeout`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if `command` is not a bare command name
    /// or `params` is not a dict, and [`ClientError`] if the request fails.
    /// Errors during the read come from the reader, and a body that stops early
    /// ends with no error (refer to [`ResponseReader`]).
    pub fn raw_command_streaming(
        &self,
        method: Method,
        command: &str,
        params: &YsonValue,
    ) -> Result<ResponseReader> {
        check_command_name(command)?;
        refuse_non_dict_parameters(command, params)?;
        let body = self.transport.open(method, command, params)?;
        Ok(ResponseReader::new(body))
    }

    /// Sends a command that this crate has no method for, and streams its
    /// request body.
    ///
    /// For a command with an input data stream (a PUT command). The client
    /// sends `body` as it reads `body`, one time, to a heavy proxy. A
    /// transaction makes such a write safe when it fails.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if `command` is not a bare command name,
    /// `params` is not a dict, or the verb is [`Method::Get`]. For other cases,
    /// returns [`ClientError`] if the request fails, which includes an error
    /// from the read of `body` itself.
    pub fn raw_command_upload(
        &self,
        method: Method,
        command: &str,
        params: &YsonValue,
        mut body: impl std::io::Read,
    ) -> Result<Vec<u8>> {
        check_command_name(command)?;
        refuse_non_dict_parameters(command, params)?;
        refuse_body_on_get(method, command, true)?;
        self.transport.upload(method, command, params, &mut body)
    }

    // -------------------------------------------------------------- helpers

    /// A copy of this client that sends each request one time.
    ///
    /// For best-effort work, where a backoff only delays a result that is
    /// known.
    fn without_retries(&self) -> Self {
        self.clone().with_retries(RetryPolicy::none())
    }

    /// API v4 puts each structured response in a dict. This function parses
    /// the body and returns the full value. [`Client::field_of`] and
    /// [`Client::value_field`] remove one level.
    fn parse_envelope(&self, body: &[u8], command: &str) -> Result<YsonValue> {
        from_slice(body, YsonFormat::Text).map_err(|e| ClientError::Decode {
            command: command.to_owned(),
            reason: format!(
                "{e}; body was {}",
                crate::error::truncate(&String::from_utf8_lossy(body), 200)
            ),
        })
    }

    fn field_of(&self, value: &YsonValue, key: &str) -> Result<YsonValue> {
        match &value.node {
            YsonNode::Map(m) => m
                .get(key.as_bytes())
                .cloned()
                .ok_or_else(|| ClientError::Decode {
                    command: key.to_owned(),
                    reason: format!(
                        "response has no {key:?}; keys were {:?}",
                        m.keys()
                            .map(|k| String::from_utf8_lossy(k).into_owned())
                            .collect::<Vec<_>>()
                    ),
                }),
            other => Err(ClientError::Decode {
                command: key.to_owned(),
                reason: format!("expected a dict, got {other:?}"),
            }),
        }
    }

    fn value_field(&self, body: &[u8], key: &str) -> Result<YsonValue> {
        let envelope = self.parse_envelope(body, key)?;
        self.field_of(&envelope, key)
    }
}

/// Returns a `create` that the cache directory did not accept as
/// [`Cached::Refused`], and each other failure as an error. Only the two
/// `create` calls in [`Client::upload_into_cache`] use it.
fn refused_or_reported(error: ClientError) -> Result<Cached> {
    if denied(&error, "create") {
        return Ok(Cached::Refused(error));
    }
    Err(error)
}

/// Returns `true` if `error` is a refusal of `command` by the cluster because
/// of an ACL.
///
/// The command and the code must agree. The code alone also catches denials
/// that no fallback helps, and the command alone catches failures of other
/// types. The function looks for the code in all of the error document, as
/// [`retry::is_retriable`] does, because an outer code is frequently a
/// category.
fn denied(error: &ClientError, command: &str) -> bool {
    matches!(
        error,
        ClientError::Cluster {
            command: failed,
            code,
            raw,
            ..
        } if failed == command
            && (*code == ACCESS_DENIED || retry::raw_contains_code(raw, &[ACCESS_DENIED]))
    )
}

/// Gives an error for a command name that addresses an item other than a
/// command.
///
/// The name goes into `/api/v4/{command}`, thus `/`, `?`, `#` or whitespace
/// changes the URL. The function accepts ASCII letters, digits and underscores,
/// which is a superset of the names in the registry.
fn check_command_name(command: &str) -> Result<()> {
    if command.is_empty() {
        return Err(ClientError::Config(
            "a raw command needs a command name, e.g. \"get_supported_features\"".to_owned(),
        ));
    }

    if let Some(bad) = command
        .chars()
        .find(|c| !c.is_ascii_alphanumeric() && *c != '_')
    {
        return Err(ClientError::Config(format!(
            "{command:?} is not a command name: it contains {bad:?}, and the name \
             goes into the request path as it is. A command is a bare name like \
             \"get_supported_features\" — the path it acts on is a parameter."
        )));
    }

    Ok(())
}

/// Gives an error for parameters that are not a dict.
///
/// `X-YT-Parameters` is always a dict ([`yson_build::empty_map`] for no
/// parameters). The client inserts a transaction ID and a mutation ID into it,
/// and that insert panics on a value of a different type.
fn refuse_non_dict_parameters(command: &str, params: &YsonValue) -> Result<()> {
    if !matches!(params.node, YsonNode::Map(_)) {
        return Err(ClientError::Config(format!(
            "{command}: command parameters are a YSON dict, and this is a \
             {:?}. A command that takes no parameters sends `yson_build::empty_map()`.",
            params.node
        )));
    }
    Ok(())
}

/// Gives an error for a request body on a verb that has no body.
///
/// `Transport::dispatch` sends a GET without a body, thus it drops a payload
/// with no message (refer to [`Method`]).
fn refuse_body_on_get(method: Method, command: &str, has_body: bool) -> Result<()> {
    if has_body && matches!(method, Method::Get) {
        return Err(ClientError::Config(format!(
            "{command}: a GET carries no request body, so the payload would be \
             dropped in silence. A command with an input data stream is a PUT."
        )));
    }
    Ok(())
}

/// One variable, as the process has it.
///
/// [`Client::from_lookup`] trims the value and applies the rule that an empty
/// value is not set.
fn environment_value(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// A cluster name with no domain, made complete with the suffix that this
/// machine got.
///
/// `hume` plus `.yt.example.net` is `hume.yt.example.net`. The condition is
/// that of the Go SDK (`yt/go/config.go`): a name with no colon, no dot and no
/// `localhost` in it. Thus `mylocalhostcluster` does not change. No suffix is
/// compiled in, which is different from Go. The function removes the dots at
/// the start and the end of the suffix. A dot at the end makes the domain
/// comparison for heavy proxies fail.
fn expanded_proxy(proxy: &str, suffix: Option<&str>) -> String {
    let proxy = proxy.trim();
    let Some(suffix) = suffix else {
        return proxy.to_owned();
    };

    if proxy.contains(':') || proxy.contains('.') || proxy.contains("localhost") {
        return proxy.to_owned();
    }
    format!("{proxy}.{}", suffix.trim_matches('.'))
}

/// The domains from `YT_HEAVY_PROXY_DOMAINS`.
///
/// Commas or whitespace divide them, and the function drops empty entries.
fn split_domains(value: &str) -> Vec<String> {
    value
        .split([',', ' ', '\t', '\n'])
        .map(str::trim)
        .filter(|domain| !domain.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Returns `true` if a variable means yes.
///
/// `1`, `true` or `yes`, without case. Each other value means no.
fn truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes"
    )
}

/// Finds a token as the `yt` CLI finds one.
///
/// `YT_TOKEN`, then `YT_TOKEN_PATH`, then `~/.yt/token`. The first one that is
/// not empty applies. This function gives no error.
fn token_from_environment() -> Option<String> {
    if let Some(token) = std::env::var("YT_TOKEN").ok().and_then(clean_token) {
        return Some(token);
    }

    if let Ok(path) = std::env::var("YT_TOKEN_PATH")
        && let Some(token) = read_token_file(std::path::Path::new(&path))
    {
        return Some(token);
    }

    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .ok()?;
    read_token_file(&std::path::Path::new(&home).join(".yt").join("token"))
}

/// Reads a token from a file, if the file has one.
fn read_token_file(path: &std::path::Path) -> Option<String> {
    std::fs::read_to_string(path).ok().and_then(clean_token)
}

/// A token without the whitespace at its ends, or nothing if the result is
/// empty.
///
/// `echo token > ~/.yt/token` adds a newline that makes authentication fail.
fn clean_token(raw: String) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Decodes a binary YSON list fragment into typed rows.
///
/// [`Client::read_table_rows`] and the row-encoder tests use this function.
fn decode_rows<T: serde::de::DeserializeOwned>(bytes: &[u8], path: &str) -> Result<Vec<T>> {
    let mut rows = Vec::new();
    let mut stream = ytsaurus_yson::StreamDeserializer::<T>::new(bytes, true);

    loop {
        match stream.next_item() {
            Ok(Some(row)) => rows.push(row),
            Ok(None) => return Ok(rows),
            Err(e) => {
                return Err(ClientError::Decode {
                    command: "read_table".to_owned(),
                    reason: format!("{path}: row {}: {e}", rows.len()),
                });
            }
        }
    }
}

/// Reads the child names from a `list` answer.
///
/// A truncated answer, which an `<incomplete=%true>` attribute marks, is an
/// error and not a short list.
fn child_names(value: &YsonValue, path: &str) -> Result<Vec<String>> {
    if matches!(
        value.attr("incomplete").map(|v| &v.node),
        Some(YsonNode::Boolean(true))
    ) {
        return Err(ClientError::Decode {
            command: "list".to_owned(),
            reason: format!(
                "{path} has more children than the cluster would list at once, so the \
                 answer it gave is not all of them"
            ),
        });
    }

    let YsonNode::List(items) = &value.node else {
        return Err(ClientError::Decode {
            command: "list".to_owned(),
            reason: format!("{path}: the answer is not a list: {:?}", value.node),
        });
    };

    items
        .iter()
        .map(|item| match &item.node {
            YsonNode::String(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
            other => Err(ClientError::Decode {
                command: "list".to_owned(),
                reason: format!("{path}: a child name is not a string: {other:?}"),
            }),
        })
        .collect()
}

/// Calculates the total of one custom statistic for the completed jobs.
///
/// The structure of a statistic is `$` → job state → job type → aggregate. This
/// function adds the `sum` of `completed` for all job types:
///
/// ```text
/// {"rows/rejected"={"$"={completed={map={count=1;max=3;min=3;sum=3}}}}}
/// ```
///
/// The function also accepts an aggregate alone.
fn completed_total(statistic: &YsonValue) -> Option<i64> {
    // `$` below a custom statistic, `$$` below a built-in statistic.
    let by_state = jobs::field(statistic, "$").or_else(|| jobs::field(statistic, "$$"));
    let Some(by_state) = by_state else {
        return jobs::field(statistic, "sum").and_then(YsonValue::as_i64);
    };

    let completed = jobs::field(by_state, "completed")?;
    let YsonNode::Map(by_type) = &completed.node else {
        return None;
    };

    let mut total: Option<i64> = None;
    for per_type in by_type.values() {
        if let Some(sum) = jobs::field(per_type, "sum").and_then(YsonValue::as_i64) {
            total = Some(total.unwrap_or(0) + sum);
        }
    }
    total
}

/// Makes sure that `data` is a complete binary YSON list fragment.
///
/// Goes through the record boundaries and does not decode.
#[cfg(test)]
fn check_complete_fragment(data: &[u8]) -> std::result::Result<(), String> {
    check_complete_yson_fragment(data, YsonFormat::Binary)
}

/// Makes sure that `data` is a complete YSON list fragment in `format`.
fn check_complete_yson_fragment(
    mut data: &[u8],
    format: YsonFormat,
) -> std::result::Result<(), String> {
    use ytsaurus_yson::{Scan, scan_value};

    let total = data.len();
    loop {
        while data
            .first()
            .is_some_and(|&byte| byte == b';' || ytsaurus_yson::is_space(byte))
        {
            data = &data[1..];
        }
        if data.is_empty() {
            return Ok(());
        }

        match scan_value(data, format) {
            Ok(Scan::Complete { len }) => data = &data[len..],
            Ok(Scan::Incomplete) => {
                return Err(format!(
                    "the response ends inside a record — {} of {total} bytes consumed; \
                     the stream was cut short",
                    total - data.len()
                ));
            }
            Err(e) => {
                return Err(format!(
                    "the response is not valid {format:?} YSON at byte {}: {e}",
                    total - data.len()
                ));
            }
        }
    }
}

fn unsupported_data_format() -> ClientError {
    ClientError::Config(
        "this ytsaurus-client version does not support the selected data format".to_owned(),
    )
}

/// Gives an error for a specification with a Skiff format that does not agree
/// with the tables that it gets. Without this check, the operation fails after
/// it wrote a part of the output.
fn refuse_skiff_table_mismatch(mismatch: Option<String>) -> Result<()> {
    match mismatch {
        Some(reason) => Err(ClientError::Config(reason)),
        None => Ok(()),
    }
}

/// Gives an error for a write to a path with a read selection, before the
/// client sends it.
///
/// The cluster ignores `columns` and `ranges` on a write and replaces the full
/// table with a 200. The [rich YPath
/// reference](https://ytsaurus.tech/docs/en/user-guide/storage/ypath) lists the
/// two for read commands only. The rule is in [`TablePath`].
fn refuse_selection_on_write(path: &TablePath) -> Result<()> {
    match path.write_refusal() {
        Some(reason) => Err(ClientError::Config(reason)),
        None => Ok(()),
    }
}

/// Gives an error for a read that has the same type of selection in the path
/// string and through the typed API. For such a read, the cluster discards the
/// selection of the string with no message. Rows and columns compose. The
/// function does not accept a string that starts with `<…>`, because this
/// client cannot parse the block.
fn refuse_mixed_selection_on_read(path: &TablePath) -> Result<()> {
    match path.read_refusal() {
        Some(reason) => Err(ClientError::Config(reason)),
        None => Ok(()),
    }
}

/// The rich YPath for direct Skiff table I/O. It has the fields of the one
/// table schema as `columns`, as the Go SDK makes them, with the attributes of
/// the path itself (append, ranges). Operation specifications configure job
/// I/O, which has more than one schema and a Variant16 table prefix.
fn skiff_table_path(path: &TablePath, format: &SkiffFormat) -> Result<YsonValue> {
    if path.selected_columns().is_some() {
        return Err(ClientError::Config(format!(
            "{}: a Skiff table read's columns are its format's fields, so \
             TablePath::columns cannot also apply — put the projection in the \
             Skiff schema, or read YSON",
            path.as_str()
        )));
    }
    // The same rule for the selection in the string: the synthesized `columns`
    // replaces `//tmp/t{a}` with no message. A row range in the string
    // composes.
    if let Some(reason) = path.selection_conflict(
        true,
        false,
        "the Skiff format's fields become",
        "the Skiff read adds",
    ) {
        return Err(ClientError::Config(reason));
    }
    if format.table_schemas().len() != 1 {
        return Err(ClientError::Config(format!(
            "Skiff table I/O requires exactly one table schema, got {}",
            format.table_schemas().len()
        )));
    }
    let schema = format.table_schema(0).map_err(|error| {
        ClientError::Config(format!(
            "Skiff table I/O has an invalid table schema: {error}"
        ))
    })?;
    let columns = schema
        .children
        .iter()
        .map(|column| {
            let name = column.name.as_deref().ok_or_else(|| {
                ClientError::Config("Skiff table I/O schema has an unnamed column".to_owned())
            })?;
            if matches!(name, "$key_switch" | "$row_index" | "$range_index") {
                return Err(ClientError::Config(format!(
                    "Skiff table I/O schema contains job-only system column {name}"
                )));
            }
            Ok(yson_build::string(name))
        })
        .collect::<Result<Vec<_>>>()?;

    // The attributes of the path itself, plus the fields of the format as
    // `columns`.
    let mut value = path.to_yson();
    value
        .attributes
        .get_or_insert_with(std::collections::BTreeMap::new)
        .insert(b"columns".to_vec(), yson_build::list(columns));
    Ok(value)
}

/// Makes sure that a returned or submitted Skiff stream has only complete rows.
///
/// `skip_row` applies the framing, schema and limit checks of the decoder, and
/// does not build or allocate rows.
fn check_complete_skiff_stream(
    data: &[u8],
    format: &SkiffFormat,
) -> std::result::Result<(), String> {
    let mut decoder = SkiffDecoder::new(data, format.clone());
    while decoder
        .skip_row()
        .map_err(|error| format!("not a complete Skiff stream: {error}"))?
        .is_some()
    {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
        time::Duration,
    };

    use super::*;
    use ytsaurus_skiff::{Encoder as SkiffEncoder, Schema, SchemaRef, Value, WireType};

    /// A real `get_operation` answer, captured from the local cluster for an
    /// operation that a caller completed early.
    const GET_OPERATION: &str = include_str!("../tests/fixtures/get_operation.yson");

    /// The readers behind `operation_state`, `operation_suspended`,
    /// `operation_status` and `operation_result_error`, on a document that a
    /// cluster sent. The capture has no `progress`, thus a different test below
    /// is for `job_statistics`.
    #[test]
    fn the_narrow_readers_agree_with_a_document_a_cluster_sent() {
        let document = from_slice(GET_OPERATION.as_bytes(), YsonFormat::Text).expect("valid YSON");

        assert_eq!(
            operation::state_of(&document).expect("the capture carries a state"),
            "completed"
        );
        assert!(
            !operation::suspended_of(&document).expect("and a boolean beside it"),
            "suspension is read from its own attribute, not from the state"
        );

        // A completed operation also has an error document, code 0 with an
        // empty message, which must not read as `Some("")`.
        assert_eq!(
            operation::result_error_of(&document),
            None,
            "a completed operation's code-0 error document is not a failure"
        );
    }

    /// `progress` → `job_statistics`, which the captured document does not
    /// have: an assumed structure, written here so that a change to the reader
    /// breaks a test.
    #[test]
    fn job_statistics_are_read_from_under_progress() {
        let document = from_slice(
            br#"{"progress"={"job_statistics"={"time"={"exec"={"$$"={"completed"={"map"={"sum"=744}}}}}}}}"#,
            YsonFormat::Text,
        )
        .expect("valid YSON");

        let statistics = operation::statistics_of(&document);
        assert!(
            jobs::field(&statistics, "time").is_some(),
            "the subtree, not the progress node that holds it: {statistics:?}"
        );

        // An operation that ran no job: empty, not missing.
        let empty = from_slice(br#"{"progress"={}}"#, YsonFormat::Text).expect("valid YSON");
        assert!(matches!(
            operation::statistics_of(&empty).node,
            YsonNode::Map(ref m) if m.is_empty()
        ));
    }

    /// An insert of the parameters of the client into a value that is not a
    /// dict panics.
    #[test]
    fn raw_parameters_that_are_not_a_dict_are_refused() {
        let client = Client::new("http://localhost:8000").with_retries(RetryPolicy::none());
        let not_a_dict = yson_build::list([yson_build::string("get_supported_features")]);

        let refused = client.raw_command(Method::Get, "get_supported_features", &not_a_dict, None);
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "a list of parameters is a mistake to report, not to panic on"
        );
        assert!(refuse_non_dict_parameters("c", &yson_build::empty_map()).is_ok());
    }

    /// An ID read from a file that `echo` wrote keeps its newline.
    #[test]
    fn an_attached_id_is_trimmed() {
        let client = Client::new("http://localhost:8000");
        assert_eq!(client.attach_operation("1-2-3-4\n").id(), "1-2-3-4");
        assert_eq!(client.attach_operation("  1-2-3-4  ").id(), "1-2-3-4");
        assert_eq!(client.attach_operation("1-2-3-4").id(), "1-2-3-4");
    }

    #[test]
    fn a_get_answer_decodes_straight_into_the_type_asked_for() {
        // What `get_as` does with the response body: the decoder ignores
        // attributes that the type does not name.
        #[derive(serde::Deserialize)]
        struct Node {
            account: String,
            #[serde(rename = "type")]
            node_type: String,
        }

        let body = br#"{"value"={"account"="tmp";"type"="table";"chunk_count"=3}}"#;
        let envelope: Envelope<Node> = from_slice(body, YsonFormat::Text).expect("decodes");

        assert_eq!(envelope.value.account, "tmp");
        assert_eq!(envelope.value.node_type, "table");
    }

    #[test]
    fn an_answer_that_does_not_fit_the_type_is_an_error_rather_than_a_default() {
        #[derive(serde::Deserialize)]
        struct Node {
            #[expect(dead_code)]
            account: String,
        }

        // No `account` at all: a default with no message gives the caller a
        // node that is not on the cluster.
        let body = br#"{"value"={"type"="table"}}"#;
        assert!(from_slice::<Envelope<Node>>(body, YsonFormat::Text).is_err());
    }

    #[test]
    fn a_complete_fragment_is_accepted() {
        // `{a=1};{a=1}`
        let one = b"{\x01\x02a=\x02\x02}";
        let mut two = one.to_vec();
        two.push(b';');
        two.extend_from_slice(one);

        assert!(check_complete_fragment(b"").is_ok());
        assert!(check_complete_fragment(one).is_ok());
        assert!(check_complete_fragment(&two).is_ok());
    }

    #[test]
    fn a_truncated_fragment_is_rejected() {
        let full = b"{\x01\x02a=\x02\x02}";
        for cut in 1..full.len() {
            let err = check_complete_fragment(&full[..cut])
                .expect_err("a cut record must not pass as complete");
            assert!(
                err.contains("cut short") || err.contains("not valid"),
                "{err}"
            );
        }
    }

    fn skiff_format() -> SkiffFormat {
        SkiffFormat::new(vec![SchemaRef::Inline(Schema::tuple([
            Schema::named("found", WireType::Uint64),
            Schema::named("rcl", WireType::String32),
        ]))])
        .expect("a named tuple is a direct-table format")
    }

    #[test]
    fn skiff_table_path_selects_schema_columns() {
        let value = skiff_table_path(&TablePath::from("//tmp/table"), &skiff_format()).unwrap();
        let rendered = ytsaurus_yson::to_string(&value, YsonFormat::Text).unwrap();
        assert_eq!(rendered, r#"<columns=[found;rcl]>"//tmp/table""#);
    }

    #[test]
    fn a_skiff_path_refuses_a_column_selection_spelled_into_its_string() {
        // The synthesized `columns` replaces `{found}` with no message.
        let refused = skiff_table_path(&TablePath::from("//tmp/table{found}"), &skiff_format());
        assert!(
            matches!(&refused, Err(ClientError::Config(reason)) if reason.contains("already selects columns")),
            "a string column selection was not refused: {refused:?}"
        );
        // The client cannot read an attribute block at the start to find if it
        // names `columns`.
        for path in [
            "<columns=[found]>//tmp/table",
            "<primary_medium=default>//tmp/table",
        ] {
            let refused = skiff_table_path(&TablePath::from(path), &skiff_format());
            assert!(
                matches!(&refused, Err(ClientError::Config(reason)) if reason.contains("cannot tell whether")),
                "{path} was not refused: {refused:?}"
            );
        }

        // A row range composes with the columns, in the string or typed.
        let ranged = skiff_table_path(&TablePath::from("//tmp/table[#0:#2]"), &skiff_format())
            .expect("a string row range is not a column selection");
        assert_eq!(
            ytsaurus_yson::to_string(&ranged, YsonFormat::Text).unwrap(),
            r#"<columns=[found;rcl]>"//tmp/table[#0:#2]""#
        );
        assert!(
            skiff_table_path(&TablePath::from("//tmp/table").range(0..2), &skiff_format()).is_ok()
        );

        // An escaped bracket is part of a node name, and Skiff can read that
        // table as it reads each other table.
        assert!(skiff_table_path(&TablePath::from(r"//tmp/t\[x\]"), &skiff_format()).is_ok());
        assert!(skiff_table_path(&TablePath::from(r"//tmp/t\{x\}"), &skiff_format()).is_ok());
    }

    #[test]
    fn skiff_stream_completeness_uses_the_declared_schema() {
        let schema = skiff_format().table_schema(0).unwrap().clone();
        let mut encoder = SkiffEncoder::new(Vec::new(), schema).unwrap();
        encoder
            .write(&Value::Tuple(vec![
                Value::Uint64(7),
                Value::Bytes(b"ok".to_vec()),
            ]))
            .unwrap();
        let complete = encoder.into_inner().unwrap();

        assert!(check_complete_skiff_stream(&complete, &skiff_format()).is_ok());
        for cut in 1..complete.len() {
            assert!(
                check_complete_skiff_stream(&complete[..cut], &skiff_format()).is_err(),
                "cut at {cut} must not pass"
            );
        }
    }

    #[test]
    fn direct_skiff_table_format_rejects_multi_table_and_job_controls() {
        let multiple = SkiffFormat::new(vec![
            SchemaRef::Inline(Schema::tuple([Schema::named("a", WireType::Uint64)])),
            SchemaRef::Inline(Schema::tuple([Schema::named("b", WireType::Uint64)])),
        ])
        .unwrap();
        assert!(matches!(
            skiff_table_path(&TablePath::from("//tmp/table"), &multiple),
            Err(ClientError::Config(_))
        ));

        let job_control =
            SkiffFormat::new(vec![SchemaRef::Inline(Schema::tuple([Schema::named(
                "$key_switch",
                WireType::Boolean,
            )]))])
            .unwrap();
        assert!(matches!(
            skiff_table_path(&TablePath::from("//tmp/table"), &job_control),
            Err(ClientError::Config(_))
        ));
    }

    #[test]
    fn skiff_table_calls_use_schema_format_columns_and_raw_streams() {
        let schema = skiff_format().table_schema(0).unwrap().clone();
        let mut encoder = SkiffEncoder::new(Vec::new(), schema).unwrap();
        encoder
            .write(&Value::Tuple(vec![
                Value::Uint64(7),
                Value::Bytes(b"ok".to_vec()),
            ]))
            .unwrap();
        let stream = encoder.into_inner().unwrap();

        let (proxy, write_request) = one_request_proxy(Vec::new());
        Client::new(&proxy)
            .write_table_with_format("//tmp/write", &stream, &DataFormat::skiff(skiff_format()))
            .unwrap();
        let write_request = write_request.join().unwrap();
        assert!(write_request.starts_with(b"PUT /api/v4/write_table HTTP/1.1\r\n"));
        let write_headers = String::from_utf8_lossy(&write_request);
        assert!(
            write_headers.contains("input_format=<table_skiff_schemas="),
            "{write_headers}"
        );
        assert!(
            write_headers.contains(r#"path=<columns=[found;rcl]>"//tmp/write""#),
            "{write_headers}"
        );
        assert!(write_request.ends_with(&stream));

        let (proxy, read_request) = one_request_proxy(stream.clone());
        let received = Client::new(&proxy)
            .read_table_with_format("//tmp/read", &DataFormat::skiff(skiff_format()))
            .unwrap();
        let read_request = read_request.join().unwrap();
        assert!(read_request.starts_with(b"GET /api/v4/read_table HTTP/1.1\r\n"));
        let read_headers = String::from_utf8_lossy(&read_request);
        assert!(
            read_headers.contains("output_format=<table_skiff_schemas="),
            "{read_headers}"
        );
        assert!(
            read_headers.contains(r#"path=<columns=[found;rcl]>"//tmp/read""#),
            "{read_headers}"
        );
        assert_eq!(received, stream);
    }

    #[test]
    fn shared_yson_table_format_uses_the_requested_yson_encoding() {
        let (proxy, request) = one_request_proxy(Vec::new());
        Client::new(&proxy)
            .write_table_with_format("//tmp/write", b"{value=one};", &DataFormat::text_yson())
            .unwrap();

        let request = request.join().unwrap();
        let request = String::from_utf8_lossy(&request);
        assert!(
            request.contains("input_format=<format=text>yson"),
            "{request}"
        );
    }

    #[test]
    fn a_raw_command_goes_where_it_says_with_the_parameters_it_was_given() {
        let (proxy, request) = one_request_proxy(br#"{"value"={};}"#.to_vec());
        let body = Client::new(&proxy)
            .raw_command(
                Method::Get,
                "get_supported_features",
                &yson_build::empty_map(),
                None,
            )
            .expect("sends");

        let request = request.join().unwrap();
        assert!(
            request.starts_with(b"GET /api/v4/get_supported_features HTTP/1.1\r\n"),
            "{}",
            String::from_utf8_lossy(&request)
        );

        let headers = String::from_utf8_lossy(&request);
        assert!(headers.contains("x-yt-parameters: {}"), "{headers}");
        // The client returns the body as it arrived, not decoded.
        assert_eq!(body, br#"{"value"={};}"#);
    }

    #[test]
    fn a_raw_command_carries_its_payload_and_its_transaction() {
        let (proxy, request) = one_request_proxy(Vec::new());
        Client::new(&proxy)
            .with_transaction("3-5d231-10001-db88")
            .raw_command(
                Method::Put,
                "write_file",
                &yson_build::map([("path", yson_build::string("//tmp/f"))]),
                Some(b"payload"),
            )
            .expect("sends");

        let request = request.join().unwrap();
        let headers = String::from_utf8_lossy(&request);

        assert!(
            request.starts_with(b"PUT /api/v4/write_file HTTP/1.1\r\n"),
            "{headers}"
        );
        assert!(request.ends_with(b"payload"), "{headers}");
        // A raw command through a client in a transaction is in the
        // transaction.
        assert!(
            headers.contains(r#"transaction_id="3-5d231-10001-db88""#),
            "{headers}"
        );
    }

    #[test]
    fn a_raw_command_is_sent_once_unless_the_caller_says_otherwise() {
        // The client sends it one time with each retry policy: the listener
        // serves one request, thus a retry waits here with no end.
        let (proxy, request) = one_request_proxy(Vec::new());
        let client = Client::new(&proxy).with_retries(RetryPolicy::none());
        client
            .raw_command(Method::Post, "concatenate", &yson_build::empty_map(), None)
            .expect("sends");
        request.join().unwrap();
    }

    #[test]
    fn a_mutation_id_is_sent_even_when_the_command_is_not_retried() {
        // The client sends the mutation ID of a caller with `Repeatable::Never`
        // too.
        let id = MutationId::new().as_retry();
        let (proxy, request) = one_request_proxy(Vec::new());
        Client::new(&proxy)
            .raw_command_with(
                Method::Post,
                "concatenate",
                &yson_build::empty_map(),
                None,
                Repeatable::Never,
                Some(&id),
            )
            .expect("sends");

        let request = request.join().unwrap();
        let sent = sent_parameters(&request);

        assert_eq!(
            parameter(&sent, "mutation_id").and_then(YsonValue::as_str),
            Some(id.as_str()),
            "{}",
            String::from_utf8_lossy(&request)
        );
        // The cluster does not accept a duplicate that is not marked as a
        // retry.
        assert_eq!(
            parameter(&sent, "retry").map(|v| &v.node),
            Some(&YsonNode::Boolean(true)),
            "{}",
            String::from_utf8_lossy(&request)
        );
    }

    /// The `X-YT-Parameters` document of a captured request, decoded.
    ///
    /// Compares values, not their text: text YSON puts a generated mutation ID
    /// in quotation marks or not, as its first hex digit sets
    /// (`ser::is_safe_unquoted`).
    fn sent_parameters(request: &[u8]) -> YsonValue {
        let head = String::from_utf8_lossy(request);
        let line = head
            .lines()
            .find(|line| {
                line.split_once(':')
                    .is_some_and(|(name, _)| name.eq_ignore_ascii_case("x-yt-parameters"))
            })
            .unwrap_or_else(|| panic!("no X-YT-Parameters header in:\n{head}"));

        let value = line
            .split_once(':')
            .expect("the header has a value")
            .1
            .trim();
        from_slice(value.as_bytes(), YsonFormat::Text)
            .unwrap_or_else(|e| panic!("parameters are not text YSON ({e}): {value}"))
    }

    /// One entry of a decoded parameter document.
    ///
    /// Not `Index`, which panics before the assertion can print the request.
    fn parameter<'a>(params: &'a YsonValue, key: &str) -> Option<&'a YsonValue> {
        match &params.node {
            YsonNode::Map(m) => m.get(key.as_bytes()),
            _ => None,
        }
    }

    #[test]
    fn a_command_name_that_would_change_the_url_is_refused() {
        // The name goes into `/api/v4/{command}` as it is.
        let client = Client::new("http://localhost:8000");
        for bad in [
            "",
            "get/../../hosts",
            "get?x=1",
            "get#frag",
            "get value",
            "get%2f",
        ] {
            let error = client
                .raw_command(Method::Get, bad, &yson_build::empty_map(), None)
                .expect_err(&format!("{bad:?} was accepted as a command name"));
            assert!(matches!(error, ClientError::Config(_)), "{bad:?}: {error}");
        }

        assert!(check_command_name("get_supported_features").is_ok());
        assert!(check_command_name("start_tx").is_ok());
        // A digit is permitted: names from the `v3` time have digits, and a
        // future command can have them.
        assert!(check_command_name("read_table_partition2").is_ok());
    }

    #[test]
    fn a_payload_on_a_get_is_refused_rather_than_dropped() {
        // A GET drops the body and completes with no error.
        let error = Client::new("http://localhost:8000")
            .raw_command(
                Method::Get,
                "read_table",
                &yson_build::empty_map(),
                Some(b"x"),
            )
            .expect_err("a GET with a body is a mistake");
        assert!(matches!(error, ClientError::Config(_)), "{error}");

        assert!(refuse_body_on_get(Method::Get, "get", false).is_ok());
        assert!(refuse_body_on_get(Method::Put, "write_file", true).is_ok());
        assert!(refuse_body_on_get(Method::Post, "create", true).is_ok());
    }

    #[test]
    fn read_file_refuses_a_body_it_will_not_hold() {
        // Through the public method, at the limit that this test sets on the
        // transport and not the 512 MiB default. A read that ignores the limit
        // fails after that, on the size `get` that this listener does not
        // answer.
        let (proxy, served) = one_gzip_request_proxy(vec![0_u8; 40_000]);
        let mut client = Client::new(&proxy);
        client.transport.set_response_limit(4_096);

        let error = client
            .read_file("//tmp/f")
            .expect_err("40 000 bytes past a 4 096-byte ceiling");

        assert!(
            matches!(error, ClientError::ResponseTooLarge { limit: 4_096, .. }),
            "{error:?}"
        );

        // The message gives the command, the limit, and the method that can
        // read this file.
        let message = error.to_string();
        assert!(message.contains("read_file"), "{message}");
        assert!(message.contains("4096"), "{message}");
        assert!(message.contains("read_file_streaming"), "{message}");

        // One request, which was the read: the error comes where the bytes
        // arrive, not after a second round trip.
        let request = served.join().unwrap();
        assert!(
            request.starts_with(b"GET /api/v4/read_file HTTP/1.1\r\n"),
            "{}",
            String::from_utf8_lossy(&request)
        );
    }

    /// `one_request_proxy`, with a gzip body that the headers declare.
    ///
    /// Shows that the limit counts decoded bytes, not wire bytes.
    fn one_gzip_request_proxy(payload: Vec<u8>) -> (String, thread::JoinHandle<Vec<u8>>) {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&payload).unwrap();
        let body = encoder.finish().unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let task = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request = read_http_request(&mut stream);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
            request
        });
        (format!("http://{address}"), task)
    }

    fn one_request_proxy(body: Vec<u8>) -> (String, thread::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let task = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request = read_http_request(&mut stream);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
            request
        });
        (format!("http://{address}"), task)
    }

    fn read_http_request(stream: &mut TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        let expected = loop {
            let read = stream.read(&mut buffer).unwrap();
            assert!(read != 0, "client closed before sending a complete request");
            request.extend_from_slice(&buffer[..read]);
            let Some(headers_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
            else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..headers_end + 4]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then_some(value.trim())
                })
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            break headers_end + 4 + content_length;
        };
        while request.len() < expected {
            let read = stream.read(&mut buffer).unwrap();
            assert!(read != 0, "client closed before sending its request body");
            request.extend_from_slice(&buffer[..read]);
        }
        request
    }

    #[test]
    fn truncation_after_a_whole_record_is_rejected() {
        let one = b"{\x01\x02a=\x02\x02}";
        let mut data = one.to_vec();
        data.push(b';');
        data.extend_from_slice(&one[..4]); // the second record stops early

        let err = check_complete_fragment(&data).expect_err("must reject");
        assert!(err.contains("cut short"), "{err}");
    }

    #[test]
    fn a_token_file_written_with_echo_still_works() {
        // `echo token > ~/.yt/token` adds a newline.
        let path = std::env::temp_dir().join(format!(
            "ytsaurus-rs-token-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&path, "  secret-token\n").expect("writes");

        assert_eq!(read_token_file(&path).as_deref(), Some("secret-token"));

        std::fs::write(&path, "\n \n").expect("writes");
        assert_eq!(read_token_file(&path), None, "whitespace is not a token");

        std::fs::remove_file(&path).ok();
        assert_eq!(
            read_token_file(&path),
            None,
            "a missing file is no token, not an error"
        );
    }

    #[test]
    fn a_listing_is_the_names_in_the_order_given() {
        let value = from_slice(br#"["t1";"t2";]"#, YsonFormat::Text).expect("valid YSON");
        assert_eq!(child_names(&value, "//tmp/x").unwrap(), ["t1", "t2"]);
    }

    #[test]
    fn a_truncated_listing_is_an_error_rather_than_a_short_list() {
        // The result of `max_size`, or of a node with too many children.
        let value =
            from_slice(br#"<"incomplete"=%true;>["t1";]"#, YsonFormat::Text).expect("valid YSON");

        let err = child_names(&value, "//tmp/x").expect_err("must not pass as a listing");
        assert!(err.to_string().contains("not all of them"), "{err}");
    }

    /// The answer of a local cluster to `exists`, captured with no change.
    const EXISTS_RESPONSE: &[u8] = br#"{"value"=%false;}"#;

    #[test]
    fn an_exists_answer_is_read_out_of_the_value_key() {
        let client = Client::new("http://localhost:8000");

        let value = client
            .value_field(EXISTS_RESPONSE, "value")
            .expect("the answer is an envelope around `value`");
        assert!(matches!(value.node, YsonNode::Boolean(false)));

        // The key is `value`, not the name of the command.
        assert!(client.value_field(EXISTS_RESPONSE, "exists").is_err());
    }

    /// The document that a local cluster returned for a job that reported three
    /// statistics, with no change.
    const CUSTOM_STATISTICS: &str = r#"{
        "bytes/read" = {"$" = {completed = {map = {count=1;max=147;min=147;sum=147}}}};
        "rows/read" = {"$" = {completed = {map = {count=1;max=7;min=7;sum=7}}}};
        "rows/rejected" = {"$" = {completed = {map = {count=1;max=3;min=3;sum=3}}}};
    }"#;

    fn statistics() -> YsonValue {
        from_slice(CUSTOM_STATISTICS.as_bytes(), YsonFormat::Text).expect("valid YSON")
    }

    #[test]
    fn a_statistic_totals_over_completed_jobs() {
        let all = statistics();

        // The name keeps its slash as one key. A walk through the path does not
        // find it.
        assert_eq!(
            jobs::field(&all, "rows/rejected").and_then(completed_total),
            Some(3)
        );
        assert_eq!(
            jobs::field(&all, "bytes/read").and_then(completed_total),
            Some(147)
        );
        assert_eq!(jobs::field(&all, "rows").and_then(completed_total), None);
    }

    #[test]
    fn job_types_are_summed_and_other_states_are_not() {
        // A MapReduce operation reports one name from its two phases. The
        // replacement of an aborted job does its work again, thus a count of
        // the aborted job gives two times the value.
        let value = from_slice(
            br#"{"$" = {
                    completed = {map = {sum=10}; partition_reduce = {sum=5}};
                    aborted   = {map = {sum=99}};
                }}"#,
            YsonFormat::Text,
        )
        .expect("valid YSON");

        assert_eq!(completed_total(&value), Some(15));
    }

    #[test]
    fn a_flat_aggregate_still_yields_a_number() {
        let value =
            from_slice(b"{count=1;max=7;min=7;sum=7}", YsonFormat::Text).expect("valid YSON");
        assert_eq!(completed_total(&value), Some(7));
    }

    #[test]
    fn an_operation_whose_jobs_all_failed_totals_nothing() {
        let value = from_slice(br#"{"$" = {failed = {map = {sum=4}}}}"#, YsonFormat::Text)
            .expect("valid YSON");
        assert_eq!(completed_total(&value), None);
    }

    #[test]
    fn from_env_explains_itself_when_unconfigured() {
        // No assertion on the process environment, only that the message tells
        // the user what to do.
        let err = ClientError::Config("YT_PROXY is not set".to_owned());
        assert!(err.to_string().contains("YT_PROXY"));
    }

    /// `Client::from_env` against a fixed environment. A plain lookup:
    /// `from_lookup` trims the values and applies the rule that an empty value
    /// is not set.
    fn from_environment(vars: &[(&str, &str)]) -> Result<Client> {
        Client::from_lookup(|name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn each_variable_reaches_the_setting_it_names() {
        // The mapping from each variable to its setter, which no other test
        // examines.
        let client = from_environment(&[
            ("YT_PROXY", "hume"),
            ("YT_PROXY_SUFFIX", ".yt.example.net"),
            ("YT_HEAVY_PROXY_DOMAINS", "proxy-zone.net, other-zone.net"),
            ("YT_FILE_CACHE", "//tmp/mine/cache"),
        ])
        .expect("YT_PROXY is set");

        assert_eq!(
            client.transport.configured_address(),
            "https://hume.yt.example.net"
        );
        assert_eq!(client.file_cache, "//tmp/mine/cache");
        // The full text: `Only([…])` holds the same names as `Under { … }`,
        // thus a `contains` check does not find that swap.
        assert_eq!(
            client.transport.heavy_hosts_debug(),
            r#"Under { domains: ["proxy-zone.net", "other-zone.net"], ignored: [] }"#
        );
    }

    #[test]
    fn a_machine_that_sets_nothing_gets_the_defaults() {
        // With no variable set, the client is that of `Client::new`.
        let bare = from_environment(&[("YT_PROXY", "http://localhost:8000")])
            .expect("YT_PROXY is set")
            .transport;
        let new = Client::new("http://localhost:8000").transport;

        assert_eq!(bare.configured_address(), new.configured_address());
        assert_eq!(bare.heavy_hosts_debug(), new.heavy_hosts_debug());
        assert_eq!(
            from_environment(&[("YT_PROXY", "http://localhost:8000")])
                .expect("YT_PROXY is set")
                .file_cache,
            Client::new("http://localhost:8000").file_cache
        );
    }

    #[test]
    fn the_wider_heavy_proxy_setting_wins_however_it_was_exported() {
        // With the two set, the wider rule applies, for each sequence of the
        // exports.
        let hosts = from_environment(&[
            ("YT_PROXY", "https://cluster.example.net"),
            ("YT_HEAVY_PROXY_DOMAINS", "proxy-zone.net"),
            ("YT_HEAVY_PROXIES_ANYWHERE", "1"),
        ])
        .expect("YT_PROXY is set")
        .transport
        .heavy_hosts_debug();

        assert!(hosts.contains("Anywhere"), "{hosts}");

        // Each value but a yes keeps the rule that the domains set.
        let hosts = from_environment(&[
            ("YT_PROXY", "https://cluster.example.net"),
            ("YT_HEAVY_PROXY_DOMAINS", "proxy-zone.net"),
            ("YT_HEAVY_PROXIES_ANYWHERE", "0"),
        ])
        .expect("YT_PROXY is set")
        .transport
        .heavy_hosts_debug();

        assert_eq!(
            hosts,
            r#"Under { domains: ["proxy-zone.net"], ignored: [] }"#
        );
    }

    #[test]
    fn a_variable_set_to_nothing_is_a_variable_that_is_not_set() {
        // `export YT_FILE_CACHE=` disables the setting and does not point the
        // cache at `""`.
        let client = from_environment(&[
            ("YT_PROXY", "  https://cluster.example.net  "),
            ("YT_FILE_CACHE", "   "),
            ("YT_HEAVY_PROXY_DOMAINS", ""),
            ("YT_PROXY_SUFFIX", ""),
        ])
        .expect("YT_PROXY is set");

        assert_eq!(
            client.transport.configured_address(),
            "https://cluster.example.net",
            "and a value that is set is trimmed"
        );
        assert_eq!(client.file_cache, Client::new("x").file_cache);
        assert_eq!(client.transport.heavy_hosts_debug(), "SameDomain");
    }

    #[test]
    fn a_proxy_set_to_nothing_is_a_proxy_that_is_not_set() {
        // An empty `YT_PROXY` is not set, and is not `https://.yt.example.net`.
        let err = from_environment(&[("YT_PROXY", "   "), ("YT_PROXY_SUFFIX", ".yt.example.net")])
            .expect_err("an empty proxy is not a proxy");

        assert!(err.to_string().contains("YT_PROXY is not set"), "{err}");
    }

    #[test]
    fn a_bare_cluster_name_is_completed_only_when_a_suffix_says_so() {
        // A cluster name with no domain.
        assert_eq!(
            expanded_proxy("hume", Some(".yt.example.net")),
            "hume.yt.example.net"
        );
        // With or without a dot at the start. A dot at the end makes each
        // domain comparison fail.
        for suffix in ["yt.example.net", "yt.example.net.", " .yt.example.net "] {
            assert_eq!(
                expanded_proxy("hume", Some(suffix.trim())),
                "hume.yt.example.net",
                "{suffix:?}"
            );
        }
        // No suffix is compiled in.
        assert_eq!(expanded_proxy("hume", None), "hume");
    }

    #[test]
    fn a_name_that_needs_no_completing_is_left_alone() {
        // The condition of Go: no colon, no dot, no `localhost`.
        for proxy in [
            "http://localhost:8000",
            "localhost",
            "hume.yt.example.net",
            "cluster.example.net",
            "10.0.0.7",
            "hume:80",
            // `contains`, not equality, as in Go.
            "mylocalhostcluster",
        ] {
            assert_eq!(expanded_proxy(proxy, Some(".yt.example.net")), proxy);
        }
    }

    #[test]
    fn domains_are_read_as_a_list_however_they_were_written() {
        assert_eq!(
            split_domains("proxy-zone.net, sas.proxy-zone.net"),
            ["proxy-zone.net", "sas.proxy-zone.net"]
        );
        assert_eq!(
            split_domains("proxy-zone.net sas.proxy-zone.net"),
            ["proxy-zone.net", "sas.proxy-zone.net"]
        );
        // A comma at the end comes from an edit of a list, and is not a domain
        // with the name "".
        assert_eq!(split_domains("proxy-zone.net,,"), ["proxy-zone.net"]);
        assert!(split_domains("  ,  ").is_empty());
    }

    #[test]
    fn only_the_three_spellings_of_yes_are_yes() {
        for value in ["1", "true", "TRUE", "yes", " Yes "] {
            assert!(truthy(value), "{value}");
        }
        // Only `1`, `true` and `yes` mean yes.
        for value in ["0", "false", "no", "on", "enabled", ""] {
            assert!(!truthy(value), "{value}");
        }
    }
}
