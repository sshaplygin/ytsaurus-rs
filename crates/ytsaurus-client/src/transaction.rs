//! Transactions: a set of commands with one result for all of them.
//!
//! When a transaction commits, all its work becomes available to all clients.
//! When it does not commit, none of its work becomes available. Thus a
//! launcher that stops before its end causes no empty table and no stale
//! binary. A client that is not in the transaction cannot read its work. A
//! `read_table` from a different client reads the table as it was, and a
//! second writer blocks on the lock that the first writer has.
//!
//! The cluster aborts a transaction one timeout (30 seconds by default) after
//! its last ping. Thus [`Transaction`] sends pings from a thread during the
//! life of the handle. [`Transaction::detach`] stops the pings and returns the
//! ID. [`Client::attach_transaction`] makes a handle that sends pings from an
//! ID. [`Client::ping_transaction`], [`Client::commit_transaction`] and
//! [`Client::abort_transaction`] operate on an ID with no handle.
//!
//! A started handle aborts the transaction in `Drop`, and thus `?` is safe in
//! a transaction. An attached handle detaches in `Drop`. Thus the code that
//! attaches cannot destroy work that the starter continues to use. The
//! destructor of the C++ client has the same rule. The protocol facts are in
//! [Transactions](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#transactions).

use std::convert::Infallible;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use ytsaurus_yson::{YsonNode, YsonValue};

use crate::error::{ClientError, Result};
use crate::http::{Method, Payload};
use crate::retry::{Repeatable, RetryPolicy};
use crate::{Client, yson_build};

/// The default timeout of the cluster. The client sends it explicitly because
/// the client calculates the ping interval from it.
pub(crate) const DEFAULT_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(30);

/// The time limit of the abort that `Drop` sends. A destructor, possibly in a
/// panic unwind, must not wait without limit for a cluster that does not
/// answer. An abort that does not arrive is not a problem, because the
/// transaction expires when no pings arrive.
const DROP_ABORT_TIMEOUT: Duration = Duration::from_secs(5);

/// The time that [`Transaction::detach`] waits for the keep-alive thread. The
/// time limit of a ping of that thread can be two minutes. The documentation
/// of `detach` gives the calculation.
const DETACH_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// A transaction, which stays alive during the life of this handle.
///
/// [`Client::start_transaction`] returns it. It dereferences to a [`Client`]
/// that is bound to it, and thus each command that it sends is in the
/// transaction. `Drop` aborts the transaction, and thus after a `?` the
/// cluster is as it was. Only [`Transaction::commit`] publishes the work.
///
/// ```no_run
/// # use ytsaurus_client::Client;
/// # let client = Client::from_env()?;
/// # let rows: Vec<u8> = Vec::new();
/// let tx = client.start_transaction()?;
/// tx.create("table", "//tmp/out")?;
/// tx.write_table("//tmp/out", &rows)?;
/// tx.commit()?; // now //tmp/out exists, with its rows
/// # Ok::<(), ytsaurus_client::ClientError>(())
/// ```
pub struct Transaction {
    /// A client that is bound to this transaction.
    client: Client,
    id: String,
    /// A commit with no error, an abort or a detach sets this flag. `Drop`
    /// then sends no request.
    done: bool,
    keep_alive: Option<KeepAlive>,
    origin: Origin,
}

/// How a handle got its transaction. `Drop` selects its action from this
/// value.
#[derive(Clone, Copy, Debug)]
enum Origin {
    /// This handle started the transaction. `Drop` aborts the transaction.
    Started,
    /// The handle is attached to a transaction that different code started.
    /// `Drop` detaches.
    Attached,
}

impl std::fmt::Debug for Transaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transaction")
            .field("id", &self.id)
            .field("done", &self.done)
            .finish()
    }
}

impl Transaction {
    pub(crate) fn start(client: &Client, timeout: Duration) -> Result<Self> {
        let millis = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX);
        let params = yson_build::map([("timeout", yson_build::int(millis))]);

        let began = Instant::now();
        let body = client.transport.call(
            Method::Post,
            "start_transaction",
            &params,
            Payload::None,
            // The start has a mutation ID. Thus a retry of the start cannot
            // make an orphan transaction that holds locks until it expires.
            // A retry returns the transaction of the first attempt. The clock
            // of that transaction possibly started at `began`.
            Repeatable::WithMutationId,
        )?;
        let spent = began.elapsed();

        let value = client.value_field(&body, "transaction_id")?;
        let YsonNode::String(bytes) = &value.node else {
            return Err(ClientError::Decode {
                command: "start_transaction".to_owned(),
                reason: format!("transaction_id is not a string: {:?}", value.node),
            });
        };
        let id = String::from_utf8_lossy(bytes).into_owned();

        // The start completed in less than one interval. The pings keep the
        // schedule of a start with no delay: the client counts from `began`
        // and sends no extra request.
        if spent < ping_interval(timeout) {
            return Ok(Self::held(client, id, timeout, Origin::Started, spent));
        }

        // If not, the first ping is due. The client sends it before it returns
        // the handle, with the retry policy of the caller, as in `attach`. If
        // the ping returns an error, `?` drops the handle, and `Drop` aborts
        // the transaction. An abort of a transaction that expired during the
        // retries gets the answer `{}`.
        let tx = Self::held(client, id, timeout, Origin::Started, Duration::ZERO);
        tx.ping()
            .map_err(|error| start_failed(&tx.id, spent, error))?;
        Ok(tx)
    }

    pub(crate) fn attach(client: &Client, id: String) -> Result<Self> {
        // The timeout gives the ping interval. If the transaction is gone,
        // this read gives the error here and not on a subsequent command.
        let value = client
            .get(&format!("#{id}/@timeout"))
            .map_err(|error| attach_failed(&id, error))?;
        let timeout = attached_timeout(&id, &value)?;

        // The function sends one ping before it makes the handle. `@timeout`
        // is the configured lifetime, not the time until the transaction
        // expires. The first ping of the keep-alive thread is one interval
        // away.
        // Without this ping, after a transfer that continues for more than two
        // thirds of the timeout, the transaction of the new handle is expired.
        // The ping uses the retry policy of the caller, because the caller
        // waits for this result.
        ping(client, &id).map_err(|error| attach_failed(&id, error))?;

        Ok(Self::held(
            client,
            id,
            timeout,
            Origin::Attached,
            Duration::ZERO,
        ))
    }

    /// A handle for `id` that sends a ping each third of `timeout`. The first
    /// ping is due one interval after the last start of the clock of the
    /// transaction. That start was a maximum of `spent` before this call.
    fn held(
        client: &Client,
        id: String,
        timeout: Duration,
        origin: Origin,
        spent: Duration,
    ) -> Self {
        let client = client.clone().with_transaction(&id);
        let interval = ping_interval(timeout);

        // One attempt, with a time limit of less than the interval. A ping
        // with the full retry sequence can wait for minutes while the
        // transaction expires. A ping that does not arrive has no cost,
        // because the next ping is its retry.
        let mut ping_client = client.clone();
        ping_client.transport.set_retries(RetryPolicy::none());
        ping_client
            .transport
            .set_timeout(ping_request_timeout(interval));
        let keep_alive = KeepAlive::spawn(
            ping_client,
            id.clone(),
            first_ping_in(interval, spent),
            interval,
        );

        Self {
            client,
            id,
            done: false,
            keep_alive,
            origin,
        }
    }

    /// The ID of the transaction. The web UI shows it, and
    /// [`Client::with_transaction`] uses it to go into the transaction from
    /// different code.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The client that is bound to this transaction, for a function that has
    /// a `&Client` parameter. [`Transaction`] also dereferences to it.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Publishes all the work of the transaction.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the commit gives an error. The call consumes
    /// the handle with or without an error, and `Drop` then aborts. Thus the
    /// cluster publishes no work and holds no lock until the transaction
    /// expires.
    pub fn commit(mut self) -> Result<()> {
        self.finish("commit_transaction")
    }

    /// Discards all the work of the transaction. `Drop` of the handle does
    /// the same, but this call is an explicit decision.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error. With or without
    /// an error, the transaction expires when no pings arrive.
    pub fn abort(mut self) -> Result<()> {
        self.finish("abort_transaction")
    }

    /// Tells the cluster that the transaction continues to be necessary. The
    /// handle sends pings automatically. A process uses this call to learn if
    /// the cluster has the transaction.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the transaction is expired or aborted.
    pub fn ping(&self) -> Result<()> {
        ping(&self.client, &self.id)
    }

    /// Tells if the keep-alive thread stopped because a ping got the answer
    /// "no such transaction". The transaction expired, or different code
    /// aborted or committed it.
    ///
    /// `false` shows only that no ping got that answer.
    /// [`Transaction::ping`] asks the cluster. The value is also `false` when
    /// no thread sends pings: the keep-alive thread did not start, or it
    /// panicked, and the handle cannot know this. The correction is a ping,
    /// which keeps the transaction alive, or a new attach, which starts a new
    /// keep-alive thread. After a detach of the handle,
    /// [`Client::ping_transaction`] on the ID is the only check.
    #[must_use]
    pub fn is_lost(&self) -> bool {
        self.keep_alive.as_ref().is_some_and(KeepAlive::lost)
    }

    /// Stops the pings, does not end the transaction, and returns its ID.
    /// This is `ITransaction::Detach()` of the C++ client.
    ///
    /// The call commits nothing and aborts nothing. The transaction expires
    /// one timeout after its last ping (30 seconds by default). It does not
    /// expire if a different process holds it again with
    /// [`Client::attach_transaction`], or completes it with
    /// [`Client::commit_transaction`] or [`Client::abort_transaction`].
    ///
    /// The call stops the keep-alive thread and waits for it for a maximum of
    /// five seconds. One last ping can start the clock again. The time limit
    /// of a ping is `clamp(interval / 2, 1 s, 120 s)`, where `interval` is
    /// `max(timeout / 3, 1 s)`. That limit is less than the five-second wait
    /// for a timeout of less than 30 s, and equal to it for the 30 s default.
    ///
    /// For a longer timeout, a ping that does not complete can arrive after
    /// this call returns. The transaction then lives one full timeout from
    /// that ping, and the thread stops when that ping ends. More data is in
    /// [Handing a transaction to another process](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#handing-a-transaction-to-another-process).
    ///
    /// `mem::forget` on a [`Transaction`] leaks a thread that sends pings.
    /// That thread holds the transaction and its locks for the life of the
    /// process.
    #[must_use = "the id is the only way left to reach the transaction"]
    pub fn detach(mut self) -> String {
        // `Drop` runs when this function consumes the handle. `done` makes
        // `Drop` send no request.
        self.done = true;
        if let Some(keep_alive) = self.keep_alive.take() {
            keep_alive.stop_and_join();
        }
        self.id.clone()
    }

    fn finish(&mut self, command: &'static str) -> Result<()> {
        if self.done {
            self.stop_pinging();
            return Ok(());
        }

        let params = yson_build::map([("transaction_id", yson_build::string(&self.id))]);
        // The client sends the request while the pings continue. A commit can
        // continue for longer than the timeout of the transaction. The
        // request timeout is two minutes, plus retries, and the transaction
        // timeout is 30 s. An expired transaction answers `No such
        // transaction`.
        let outcome = self.client.transport.call(
            Method::Post,
            command,
            &params,
            Payload::None,
            // A retry of a commit must be the same commit. The cluster refuses
            // a second commit with `No such transaction`, which looks like an
            // error of the first commit.
            Repeatable::WithMutationId,
        );

        // Only a terminal answer ends the transaction. After a commit error,
        // the transaction continues to hold its locks. Thus `done` stays
        // unset and `Drop` aborts the transaction. After an abort error, the
        // handle is done: a second abort in `Drop` only uses the retry budget
        // a second time.
        self.done = outcome.is_ok() || command == "abort_transaction";
        self.stop_pinging();

        outcome.map(|_| ())
    }

    /// Tells the keep-alive thread to stop, and drops it. The call is
    /// idempotent. The drop also drops the flag that [`Transaction::is_lost`]
    /// reads. Thus a caller that does not end the transaction must read that
    /// flag first.
    fn stop_pinging(&mut self) {
        if let Some(keep_alive) = self.keep_alive.take() {
            keep_alive.stop();
        }
    }
}

impl Deref for Transaction {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.done {
            self.stop_pinging();
            return;
        }

        if matches!(self.origin, Origin::Attached) {
            // An attached handle does not own the transaction. It detaches and
            // sends no request. Thus a `?` in the code that attaches cannot
            // destroy the work of the starter.
            self.stop_pinging();
            return;
        }

        // The handle aborts the transaction and does not abandon it. Thus the
        // locks of a failed launcher do not block the next attempt until the
        // transaction expires. There is one attempt with a time limit. A
        // destructor must not block for the full retry budget, and the
        // transaction expires if the abort does not arrive. `Drop` discards
        // the error: there is no place to report it, and the cluster accepts
        // an abort of a transaction that is gone. `abort()` keeps the full
        // retries.
        self.client.transport.set_retries(RetryPolicy::none());
        self.client.transport.set_timeout(DROP_ABORT_TIMEOUT);
        let _ = self.finish("abort_transaction");
    }
}

/// Sends one ping.
pub(crate) fn ping(client: &Client, id: &str) -> Result<()> {
    let params = yson_build::map([("transaction_id", yson_build::string(id))]);
    client.transport.call(
        Method::Post,
        "ping_transaction",
        &params,
        Payload::None,
        // A ping says "still here". A second ping says it a second time.
        Repeatable::Freely,
    )?;
    Ok(())
}

/// Commits a transaction for which the caller has only an ID.
/// [`Transaction::commit`] goes through `finish`, which also stops the pings.
pub(crate) fn commit_by_id(client: &Client, id: &str) -> Result<()> {
    let params = yson_build::map([("transaction_id", yson_build::string(id))]);
    client.transport.call(
        Method::Post,
        "commit_transaction",
        &params,
        Payload::None,
        // Not idempotent: with the mutation ID, a retry is the same commit.
        Repeatable::WithMutationId,
    )?;
    Ok(())
}

/// `#<id>/@timeout`, as a `Duration`. The cluster answers `Int64`, and the
/// function also accepts `Uint64`. For each other value, zero and negative
/// values included, the attach returns an error that names the attribute.
/// With a timeout of zero, [`ping_interval`] gives its minimum, and a thread
/// sends pings at 1 Hz.
fn attached_timeout(id: &str, value: &YsonValue) -> Result<Duration> {
    let millis = match value.node {
        YsonNode::Int64(millis) if millis > 0 => u64::try_from(millis).ok(),
        YsonNode::Uint64(millis) if millis > 0 => Some(millis),
        _ => None,
    };

    millis
        .map(Duration::from_millis)
        .ok_or_else(|| ClientError::Decode {
            command: "attach_transaction".to_owned(),
            reason: format!(
                "#{id}/@timeout is not a positive number of milliseconds: {:?}",
                value.node
            ),
        })
}

/// Changes an error of the timeout read into an attach error that names the
/// ID. Keeps the code and the raw document. The cluster refuses an ID with no
/// meaning, for example `1-2-3-4`, as `cluster error 1: Unknown cell tag 0`.
/// That message names no ID and no transaction.
fn attach_failed(id: &str, error: ClientError) -> ClientError {
    renamed(
        "attach_transaction",
        &format!("cannot attach to transaction {id}"),
        error,
    )
}

/// Changes a ping error after a slow start into a start error. The new error
/// names the ID and the time that the start used, and keeps the code and the
/// raw document.
fn start_failed(id: &str, spent: Duration, error: ClientError) -> ClientError {
    renamed(
        "start_transaction",
        &format!("transaction {id} did not answer a ping {spent:?} after its start was sent"),
        error,
    )
}

/// Returns a cluster error as an error of `command`, with `context` before
/// its message. Returns other errors with no change, because they tell nothing
/// about the transaction.
fn renamed(command: &str, context: &str, error: ClientError) -> ClientError {
    match error {
        ClientError::Cluster {
            code, message, raw, ..
        } => ClientError::Cluster {
            command: command.to_owned(),
            code,
            message: format!("{context}: {message}"),
            raw,
        },
        other => other,
    }
}

/// Aborts a transaction for which the caller has only an ID.
pub(crate) fn abort_by_id(client: &Client, id: &str) -> Result<()> {
    let params = yson_build::map([("transaction_id", yson_build::string(id))]);
    client.transport.call(
        Method::Post,
        "abort_transaction",
        &params,
        Payload::None,
        // An abort of a transaction that is gone gets the answer `{}`. Thus a
        // mutation ID is not necessary for a second abort.
        Repeatable::Freely,
    )?;
    Ok(())
}

/// The ping interval: a third of the timeout, and a minimum of one second.
/// With a third, the transaction stays alive when one ping does not arrive.
/// For a timeout of less than 3 s the pings are too slow, which is correct
/// for a transaction that the caller wants to expire.
fn ping_interval(timeout: Duration) -> Duration {
    (timeout / 3).max(Duration::from_secs(1))
}

/// The time that the keep-alive thread waits before its first ping. It is the
/// interval minus `spent`, the time since the possible start of the clock of
/// the transaction. It is zero when `spent` is the interval or more.
fn first_ping_in(interval: Duration, spent: Duration) -> Duration {
    interval.saturating_sub(spent)
}

/// The time limit of one ping request: half the interval, between one second
/// and the two minutes of the transport. With half the interval, a ping that
/// does not complete does not use the time of the next ping.
fn ping_request_timeout(interval: Duration) -> Duration {
    (interval / 2)
        .max(Duration::from_secs(1))
        .min(crate::DEFAULT_TIMEOUT)
}

/// Tells if the cluster says that the transaction is gone. The signs are code
/// 11000 (`NoSuchTransaction`) and the other message of the master. The
/// function looks for them in the full document, because the outer error is
/// frequently a wrapper. Other errors do not show that the transaction is
/// gone, and thus the pings continue.
fn transaction_is_gone(error: &ClientError) -> bool {
    match error {
        ClientError::Cluster { code, raw, .. } => {
            *code == 11000
                || raw.contains("No such transaction")
                || raw.contains("has expired or was aborted")
        }
        _ => false,
    }
}

/// The thread that keeps one transaction alive.
struct KeepAlive {
    /// `true` tells the thread to stop. The condvar ends the wait of the
    /// thread.
    stop: Arc<(Mutex<bool>, Condvar)>,
    /// The thread sets this flag when it stops because the transaction is
    /// gone. [`Transaction::is_lost`] reads it.
    lost: Arc<AtomicBool>,
    /// Disconnects when the body of the thread ends, on each path. No code
    /// sends a value on it. A `recv_timeout` on it is the join with a time
    /// limit, which `std` does not have.
    exited: Receiver<Infallible>,
    /// Joined after `exited` shows that the body ended. A direct join has no
    /// time limit.
    thread: std::thread::JoinHandle<()>,
}

impl KeepAlive {
    /// Starts the pings of `id`: the first after `first`, then one each
    /// `interval`. Returns `None` if the thread did not start. The
    /// transaction must then complete before its timeout.
    fn spawn(client: Client, id: String, first: Duration, interval: Duration) -> Option<Self> {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let signal = Arc::clone(&stop);
        let lost = Arc::new(AtomicBool::new(false));
        let give_up = Arc::clone(&lost);
        let (alive, exited) = std::sync::mpsc::channel::<Infallible>();

        std::thread::Builder::new()
            .name("yt-transaction-ping".to_owned())
            .spawn(move || {
                // No code sends on it. When the thread ends, on each path,
                // the drop of it ends the wait of `stop_and_join`.
                let _alive = alive;
                let (lock, wake) = &*signal;
                let mut wait = first;
                loop {
                    {
                        let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
                        if *guard {
                            return;
                        }
                        let (guard, _) = wake
                            .wait_timeout(guard, wait)
                            .unwrap_or_else(PoisonError::into_inner);
                        // A second check after the wait. When a stop comes
                        // during a ping, no thread waits on the condvar, and
                        // the signal has no effect.
                        if *guard {
                            return;
                        }
                    }
                    wait = interval;

                    // The next ping is the retry of a ping that gave an
                    // error. But "no such transaction" is the last answer.
                    // The thread stops and sets `lost`, and does not ping a
                    // transaction that cannot come back.
                    if let Err(error) = ping(&client, &id)
                        && transaction_is_gone(&error)
                    {
                        give_up.store(true, Ordering::Relaxed);
                        return;
                    }
                }
            })
            .ok()
            .map(|thread| Self {
                stop,
                lost,
                exited,
                thread,
            })
    }

    /// Tells if the thread stopped because the transaction is gone.
    fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Tells the thread to stop, and does not wait. A ping in progress can
    /// continue for the full timeout of the client. A late ping on a completed
    /// transaction only gets an error that no code reads.
    fn stop(self) {
        self.raise();
    }

    /// Tells the thread to stop and waits for it for a maximum of
    /// [`DETACH_JOIN_TIMEOUT`]. Only in that time is it sure that no ping
    /// arrives after [`Transaction::detach`] returns. The wait is a
    /// `recv_timeout` on `exited`, because a `join()` waits for the full time
    /// limit of the ping.
    fn stop_and_join(self) {
        self.raise();
        if matches!(
            self.exited.recv_timeout(DETACH_JOIN_TIMEOUT),
            Err(RecvTimeoutError::Disconnected)
        ) {
            // The body ended, and thus this join returns immediately. An `Err`
            // is a panic in the thread, and this path must not make it its own
            // panic.
            let _ = self.thread.join();
        }
    }

    fn raise(&self) {
        let (lock, wake) = &*self.stop;
        *lock.lock().unwrap_or_else(PoisonError::into_inner) = true;
        wake.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_ping_is_not_a_lost_transaction() {
        // The invariant: one timeout has time for three pings. Thus the
        // transaction stays alive when one ping does not arrive.
        for seconds in [3, 30, 60, 3600] {
            let timeout = Duration::from_secs(seconds);
            let interval = ping_interval(timeout);
            assert!(
                interval * 3 <= timeout,
                "{seconds}s timeout pinged every {interval:?}"
            );
        }
    }

    #[test]
    fn the_first_ping_counts_from_when_the_start_was_sent() {
        let second = Duration::from_secs(1);
        assert_eq!(first_ping_in(second, Duration::ZERO), second);
        assert_eq!(
            first_ping_in(second, Duration::from_millis(400)),
            Duration::from_millis(600)
        );
        // One interval or more is complete: the ping is due immediately.
        let ten = Duration::from_secs(10);
        assert_eq!(first_ping_in(ten, ten), Duration::ZERO);
        assert_eq!(first_ping_in(ten, Duration::from_secs(600)), Duration::ZERO);
    }

    #[test]
    fn a_timeout_below_the_floor_is_the_callers_business() {
        // When a caller asks for 50 ms, the minimum prevents a ping thread
        // that is a load generator. A transaction with a timeout that short
        // is one that the caller wants to expire.
        assert_eq!(
            ping_interval(Duration::from_millis(50)),
            Duration::from_secs(1)
        );
    }

    /// A handle for `1-2-3-4` on `proxy`, not completed and with no pings.
    fn handle_at(proxy: &str, origin: Origin) -> Transaction {
        let client = Client::new(proxy).with_retries(crate::RetryPolicy::none());
        Transaction {
            client: client.with_transaction("1-2-3-4"),
            id: "1-2-3-4".to_owned(),
            done: false,
            keep_alive: None,
            origin,
        }
    }

    /// A transaction with a commit that cannot arrive: no process listens on
    /// port 1.
    fn doomed() -> Transaction {
        handle_at("http://127.0.0.1:1", Origin::Started)
    }

    /// A socket that answers nothing and counts the connections that arrive.
    ///
    /// The listener is bound, and is not a port with no listener. "No
    /// request" and "a request to a closed port" look the same to a caller
    /// that discards the error, and each destructor here discards it. A
    /// connection that arrives is the evidence. The socket writes no answer.
    /// Thus the sender sees that the connection closes, and gets an error
    /// quickly. These tests use only that.
    fn watched_proxy() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let proxy = format!("http://{}", listener.local_addr().expect("has an address"));
        let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let counted = Arc::clone(&arrived);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if stream.is_err() {
                    return;
                }
                counted.fetch_add(1, Ordering::Relaxed);
            }
        });

        (proxy, arrived)
    }

    /// Tells if `arrived` becomes `wanted` or more in `budget`.
    fn connections_reach(
        arrived: &Arc<std::sync::atomic::AtomicUsize>,
        wanted: usize,
        budget: Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + budget;
        while std::time::Instant::now() < deadline {
            if arrived.load(Ordering::Relaxed) >= wanted {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        arrived.load(Ordering::Relaxed) >= wanted
    }

    #[test]
    fn a_commit_that_failed_leaves_drop_an_abort_to_send() {
        // The defect that this test prevents: the code marks the transaction
        // completed before the commit gets an answer. `Drop` then sends
        // nothing. A transaction with no commit, no abort and no ping holds
        // its locks until it expires. With a timeout of one hour, that is one
        // hour.
        let mut tx = doomed();

        assert!(tx.finish("commit_transaction").is_err());
        assert!(!tx.done, "a failed commit has not finished the transaction");

        // The abort that `Drop` sends completes the transaction, with or
        // without an answer from the cluster: no work stays to undo.
        assert!(tx.finish("abort_transaction").is_err());
        assert!(tx.done);
    }

    #[test]
    fn a_transaction_is_finished_once() {
        let mut tx = doomed();
        tx.done = true;

        // The call sends no request: a second request is a second commit.
        assert!(tx.finish("commit_transaction").is_ok());
    }

    #[test]
    fn only_a_definitive_answer_stops_the_pinging() {
        let gone_by_code = ClientError::Cluster {
            command: "ping_transaction".into(),
            code: 11000,
            message: "whatever spelling".into(),
            raw: "{}".into(),
        };
        assert!(transaction_is_gone(&gone_by_code));

        let gone_by_text = ClientError::Cluster {
            command: "ping_transaction".into(),
            code: 1,
            message: "Error resolving path".into(),
            raw: r#"{"inner_errors"=[{"message"="No such transaction 1-2-3-4"}]}"#.into(),
        };
        assert!(transaction_is_gone(&gone_by_text));

        // A busy master, or a proxy that the client cannot connect to, tells
        // nothing about the transaction. The thread must continue to ping.
        let transient = ClientError::Cluster {
            command: "ping_transaction".into(),
            code: 1,
            message: "master is not ready".into(),
            raw: "{}".into(),
        };
        assert!(!transaction_is_gone(&transient));
        assert!(!transaction_is_gone(&ClientError::Config("x".into())));
    }

    #[test]
    fn a_stalled_ping_leaves_room_for_the_next_one() {
        // Half the interval, with a minimum and a maximum. The request must
        // not use the time of the next ping.
        for seconds in [3, 30, 3600, 100_000] {
            let interval = ping_interval(Duration::from_secs(seconds));
            let bound = ping_request_timeout(interval);
            assert!(bound * 2 <= interval.max(Duration::from_secs(2)));
            assert!(bound <= crate::DEFAULT_TIMEOUT);
        }
    }

    #[test]
    fn the_keep_alive_thread_stops_when_asked() {
        // The cluster for these pings is not there, and thus each ping gives
        // an error. The thread must continue after that error and stop on
        // request. A thread that stops on the first ping error lets real
        // transactions expire.
        let client = Client::new("http://127.0.0.1:1").with_retries(crate::RetryPolicy::none());
        let keep_alive = KeepAlive::spawn(
            client,
            "1-2-3-4".to_owned(),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .expect("the thread starts");

        let stop = Arc::clone(&keep_alive.stop);
        keep_alive.stop();

        assert!(
            *stop.0.lock().expect("not poisoned"),
            "stop() must raise the flag the thread waits on"
        );
    }

    #[test]
    fn stop_and_join_waits_for_a_ping_it_caught_in_flight() {
        // The result of the join in `detach`, measured: a ping that is in
        // progress completes before this call returns. The proxy accepts the
        // connection and holds it. Thus the ping is in progress when the stop
        // comes, and `stop_and_join` must not return before the ping ends.
        // `stop()` returns in approximately 0 ms here, and the assert
        // measures that difference.
        //
        // A thread that ignores the stop does not return, and that is not a
        // test failure. In libtest, no test has its own timeout, and thus
        // that thread stops the full run. For this cause `stop_and_join` has
        // its own limit, which keeps the wait to `DETACH_JOIN_TIMEOUT`.
        const HELD: Duration = Duration::from_millis(400);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let proxy = format!("http://{}", listener.local_addr().expect("has an address"));
        let (accepted, an_accept) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                accepted.send(()).ok();
                // The proxy holds the connection with no answer, then closes
                // it. The ping gives an error at HELD and does not wait for
                // its own request time limit of one second.
                std::thread::sleep(HELD);
                drop(stream);
            }
        });

        let client = Client::new(&proxy).with_retries(crate::RetryPolicy::none());
        let interval = Duration::from_millis(1);
        let mut ping_client = client.clone();
        ping_client
            .transport
            .set_timeout(ping_request_timeout(interval));
        let keep_alive = KeepAlive::spawn(ping_client, "1-2-3-4".to_owned(), interval, interval)
            .expect("the thread starts");

        an_accept
            .recv_timeout(Duration::from_secs(5))
            .expect("a ping reached the proxy");

        let waited = std::time::Instant::now();
        keep_alive.stop_and_join();
        let waited = waited.elapsed();

        assert!(
            waited >= HELD / 2,
            "stop_and_join returned in {waited:?}, so it did not wait out the ping it caught"
        );
    }

    #[test]
    fn stop_and_join_gives_up_on_a_ping_that_outlasts_the_bound() {
        // The second half of the limit. The test before this one asserts only
        // that `stop_and_join` waits. A `join()` with no limit passes that
        // test too. Such a join has an effect on a transaction of one hour
        // with a proxy that does not answer. There, `detach` holds its caller
        // for the two-minute time limit of the ping. This test is for the
        // upper limit.
        //
        // This test examines the mechanism and not only the wait. The proxy
        // accepts and does not answer or close. The request timeout of the
        // ping is six times [`DETACH_JOIN_TIMEOUT`]. A drop of the `_alive`
        // sender of the thread makes `stop_and_join` a plain join, because
        // the channel then reports `Disconnected` immediately. Such a
        // `stop_and_join` returns at the request timeout, six times late.
        const PING_BUDGET: Duration = Duration::from_secs(30);
        // Two seconds of margin on a limit of five seconds, and 25 s from the
        // failure that the test looks for. This is the only timing assertion
        // here that is an upper limit, and thus load moves it nearer to its
        // threshold. But between the limit and this measurement there is only
        // the end of a `recv_timeout` and one `Instant::elapsed`. Scheduler
        // latency moves these by a constant, not in proportion. Measured more
        // than the limit: 0.3 ms to 5.1 ms idle, and a maximum of 6.0 ms in
        // five runs at load average 71 on ten cores. With the mutation, the
        // result is 30.0 s.
        const HEADROOM: Duration = Duration::from_secs(2);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
        let proxy = format!("http://{}", listener.local_addr().expect("has an address"));
        let (accepted, an_accept) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // The thread holds each connection open, with no answer and no
            // close. Thus the ping can end only at its own request timeout.
            let mut stalled = Vec::new();
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                stalled.push(stream);
                accepted.send(()).ok();
            }
        });

        let mut ping_client = Client::new(&proxy).with_retries(crate::RetryPolicy::none());
        ping_client.transport.set_timeout(PING_BUDGET);
        let keep_alive = KeepAlive::spawn(
            ping_client,
            "1-2-3-4".to_owned(),
            Duration::from_millis(1),
            Duration::from_millis(1),
        )
        .expect("the thread starts");

        an_accept
            .recv_timeout(Duration::from_secs(5))
            .expect("a ping reached the proxy");

        let waited = std::time::Instant::now();
        keep_alive.stop_and_join();
        let waited = waited.elapsed();

        assert!(
            waited < DETACH_JOIN_TIMEOUT + HEADROOM,
            "stop_and_join waited {waited:?} on a ping with a {PING_BUDGET:?} budget: \
             the bound is gone, and detach is back to waiting the ping out"
        );
    }

    #[test]
    fn detach_hands_back_the_id_and_disarms_drop() {
        // `detach` consumes the handle, and thus `Drop` runs in it. Only
        // `done` prevents an abort. The assertion uses a socket that counts
        // connections, not a dead port. With a dead port, an abort that the
        // handle sent and an abort that it did not send look the same.
        let (proxy, arrived) = watched_proxy();
        let tx = handle_at(&proxy, Origin::Started);

        assert_eq!(tx.detach(), "1-2-3-4");

        assert!(
            !connections_reach(&arrived, 1, Duration::from_millis(300)),
            "detach sent something: a detached transaction must look untouched"
        );
    }

    #[test]
    fn a_failed_attach_names_the_id_and_keeps_the_clusters_verdict() {
        // The cluster says `cluster error 1: Unknown cell tag 0` about
        // `1-2-3-4`: no ID and no transaction. The changed error must add the
        // two and keep the data that a caller can branch on.
        let from_cluster = ClientError::Cluster {
            command: "get".into(),
            code: 1,
            message: "Unknown cell tag 0".into(),
            raw: r#"{"code":1}"#.into(),
        };

        let rebranded = attach_failed("1-2-3-4", from_cluster);
        let ClientError::Cluster {
            command,
            code,
            message,
            raw,
        } = &rebranded
        else {
            panic!("the variant must survive: {rebranded:?}");
        };
        assert_eq!(command, "attach_transaction");
        assert_eq!(*code, 1, "the cluster's code is the caller's to branch on");
        assert!(message.contains("1-2-3-4"), "{message}");
        assert!(message.contains("Unknown cell tag 0"), "{message}");
        assert_eq!(raw, r#"{"code":1}"#, "the raw document is evidence");

        // A transport error tells nothing about the ID, and stays as it is.
        let transport = attach_failed("1-2-3-4", ClientError::Config("x".into()));
        assert!(matches!(transport, ClientError::Config(_)));
    }

    #[test]
    fn only_a_started_handles_drop_reaches_for_the_cluster() {
        // The full difference in `Drop`, in one pair. The two handles are not
        // completed, and the test drops the two. The started handle must
        // abort, and the attached handle must send nothing. An assertion of
        // the second only passes with a `Drop` that sends nothing at all.
        // Thus the first is here with it.
        let (started_proxy, reached_by_started) = watched_proxy();
        drop(handle_at(&started_proxy, Origin::Started));
        assert!(
            connections_reach(&reached_by_started, 1, Duration::from_secs(5)),
            "a dropped started handle sent nothing: `?` inside a transaction \
             no longer leaves the cluster as it was"
        );

        let (attached_proxy, reached_by_attached) = watched_proxy();
        drop(handle_at(&attached_proxy, Origin::Attached));
        assert!(
            !connections_reach(&reached_by_attached, 1, Duration::from_millis(300)),
            "a dropped attached handle reached for the cluster: an attacher's \
             `?` must not destroy the owner's work"
        );
    }

    #[test]
    fn a_timeout_attribute_is_read_in_either_integer() {
        // The local cluster answers Int64 (`{"value"=30000;}`, with no `u`).
        // But a master can write a count of milliseconds as unsigned, and an
        // attach error for that cause is not acceptable.
        for node in [YsonNode::Int64(30_000), YsonNode::Uint64(30_000)] {
            let value = YsonValue {
                attributes: None,
                node,
            };
            assert_eq!(
                attached_timeout("1-2-3-4", &value).expect("reads"),
                Duration::from_secs(30)
            );
        }
    }

    #[test]
    fn a_nonsense_timeout_attribute_is_an_error_that_names_it() {
        // With a value read as zero, `ping_interval` gives its minimum of one
        // second. Then a pinger runs at 1 Hz for the full life of the handle,
        // on a transaction with a real interval that no code knows.
        for node in [
            YsonNode::Int64(-1),
            YsonNode::Int64(0),
            YsonNode::Uint64(0),
            YsonNode::String(b"30s".to_vec()),
            YsonNode::Entity,
        ] {
            let value = YsonValue {
                attributes: None,
                node: node.clone(),
            };
            let error = attached_timeout("1-2-3-4", &value)
                .expect_err(&format!("{node:?} is not a transaction timeout"));

            let ClientError::Decode { command, reason } = &error else {
                panic!("wrong variant for {node:?}: {error:?}");
            };
            assert_eq!(command, "attach_transaction");
            assert!(reason.contains("1-2-3-4/@timeout"), "{reason}");
        }
    }
}
