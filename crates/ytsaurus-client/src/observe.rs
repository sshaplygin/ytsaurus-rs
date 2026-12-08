//! The messages that the client gives about itself while it operates. There
//! are three messages. The client sends a command again. The file cache does
//! not accept the worker of this caller. `/hosts` named no heavy proxy that
//! the client can use.
//!
//! - With the `tracing` feature off (the default), each message is a line on
//!   stderr. There is no dependency.
//! - With the feature on, each attempt runs in a span. The span has the
//!   command, the attempt number and the time of the attempt. Each message
//!   is a `WARN` event with the same facts as fields. With no subscriber
//!   installed, the client also prints the stderr line. Cargo unifies
//!   features across the graph, so a launcher can get the feature although
//!   it did not ask for it.
//!
//! The retry event is not in the span of the attempt, because the attempt is
//! ended, so the event names the command. The feature is off by default for
//! the same cause as `tls`: worker binaries cross-compile to musl with only
//! the Rust toolchain. The data that the cluster records has no dependency
//! (refer to [`TraceContext`](crate::TraceContext)).

use std::time::Duration;

use crate::error::{ClientError, Result};

/// Runs one attempt of `command` and measures its time.
///
/// There is one span for each attempt, not for each command. Thus a command
/// that the client sends again shows the time of each attempt. For a
/// streaming command the span ends when the response headers come. The
/// caller reads the body after that.
#[cfg(feature = "tracing")]
pub(crate) fn attempt<T>(
    command: &str,
    attempt: u32,
    action: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let span = tracing::info_span!(
        "ytsaurus.command",
        command = %command,
        attempt,
        elapsed_ms = tracing::field::Empty,
    );
    let _entered = span.enter();

    let started = std::time::Instant::now();
    let result = action();
    span.record("elapsed_ms", started.elapsed().as_secs_f64() * 1e3);

    if let Err(error) = &result {
        // `DEBUG`: `retrying` reports an error that the client tries again,
        // and the caller gets an error that the client does not try again.
        tracing::debug!(error = %error, "the attempt failed");
    }

    result
}

#[cfg(not(feature = "tracing"))]
pub(crate) fn attempt<T>(
    _command: &str,
    _attempt: u32,
    action: impl FnOnce() -> Result<T>,
) -> Result<T> {
    action()
}

/// Says that `command` gave an error and that the client sends it again.
///
/// `attempt` is the attempt that gave the error and `of` is the permitted
/// number of attempts. The count is the same as the `attempt` field of the
/// span.
///
/// The client does not call this function when [`RetryPolicy::quiet`] is
/// set, which is the default in a job. The stderr of a job is a buffer with
/// a limit, and a subscriber there usually writes to it.
///
/// [`RetryPolicy::quiet`]: crate::RetryPolicy::quiet
#[cfg(feature = "tracing")]
pub(crate) fn retrying(command: &str, error: &ClientError, wait: Duration, attempt: u32, of: u32) {
    tracing::warn!(
        command = %command,
        attempt,
        of,
        retry_in_s = wait.as_secs_f64(),
        error = %error,
        "the command failed; retrying"
    );

    if let Some(line) = stderr_fallback(command, error, wait, attempt, of) {
        eprintln!("{line}");
    }
}

/// The text to print on stderr after the event, if there is one.
///
/// `Some` when no subscriber is installed, because a different crate in the
/// graph possibly set the feature on. `None` when a subscriber is installed,
/// so that the message does not occur two times. The function returns the
/// text and does not print it, so that a test can examine it.
#[cfg(feature = "tracing")]
fn stderr_fallback(
    command: &str,
    error: &ClientError,
    wait: Duration,
    attempt: u32,
    of: u32,
) -> Option<String> {
    unheard().then(|| retry_message(command, error, wait, attempt, of))
}

/// Tells if no subscriber got the event.
///
/// True when the current dispatcher, global or thread-local, is the
/// `NoSubscriber` of `tracing`.
#[cfg(feature = "tracing")]
fn unheard() -> bool {
    tracing::dispatcher::get_default(tracing::Dispatch::is::<tracing::subscriber::NoSubscriber>)
}

#[cfg(not(feature = "tracing"))]
pub(crate) fn retrying(command: &str, error: &ClientError, wait: Duration, attempt: u32, of: u32) {
    eprintln!("{}", retry_message(command, error, wait, attempt, of));
}

/// Says that the file cache does not accept the worker of this caller, and
/// that the client uploads the worker with no cache.
///
/// Without this message, each launch sends the full binary again with no
/// sign of the cause. The correction is [`Client::with_file_cache`] with a
/// path that this caller can write to. A launcher gives the message one time
/// for each upload, so [`RetryPolicy::quiet`] does not mute it.
///
/// [`Client::with_file_cache`]: crate::Client::with_file_cache
/// [`RetryPolicy::quiet`]: crate::RetryPolicy::quiet
pub(crate) fn cache_refused(cache: &str, error: &ClientError) {
    #[cfg(feature = "tracing")]
    tracing::warn!(
        cache = %cache,
        error = %error,
        "the file cache cannot be written to; uploading the worker uncached"
    );

    if let Some(line) = cache_fallback(cache, error) {
        eprintln!("{line}");
    }
}

/// The text to give on stderr about the cache, if there is one.
///
/// The rule is the same as for [`stderr_fallback`], in the two feature
/// configurations, and each configuration has a test.
#[cfg(feature = "tracing")]
fn cache_fallback(cache: &str, error: &ClientError) -> Option<String> {
    unheard().then(|| cache_message(cache, error))
}

#[cfg(not(feature = "tracing"))]
fn cache_fallback(cache: &str, error: &ClientError) -> Option<String> {
    // This build has no subscriber.
    Some(cache_message(cache, error))
}

/// The fallback message as a line of text.
///
/// Names the refused path, the error of the cluster (an ACL error is not a
/// network error), and the setter that corrects it.
fn cache_message(cache: &str, error: &ClientError) -> String {
    format!(
        "ytsaurus-client: the file cache at {cache} cannot be written to \
         ({error}); uploading the worker uncached, which re-sends it on every \
         launch. Client::with_file_cache — or YT_FILE_CACHE, for a client built \
         by Client::from_env — points it at a path you can write to."
    )
}

/// The retry message as a line of text.
///
/// It is not in the `eprintln!` so that a test can assert on it.
fn retry_message(
    command: &str,
    error: &ClientError,
    wait: Duration,
    attempt: u32,
    of: u32,
) -> String {
    format!(
        "ytsaurus-client: {command} failed ({error}); \
         retrying in {:.1}s (attempt {attempt} of {of})",
        wait.as_secs_f64()
    )
}

/// The number of refused names that the message gives in full before it
/// counts the others.
const NAMED_REFUSALS: usize = 3;

/// Says that `/hosts` named heavy proxies and this client used none of them.
///
/// The client says this a maximum of one time for each client, when its
/// first lookup refuses all the names. Without the message, the only symptom
/// is a subsequent `Control proxy may not serve heavy
/// requests with input data`. That error does not name `/hosts` or the names
/// that this client refused. `refused` is one clause for each name, with its
/// cause. [`RetryPolicy::quiet`] mutes it, as it mutes [`retrying`].
///
/// [`RetryPolicy::quiet`]: crate::RetryPolicy::quiet
#[cfg(feature = "tracing")]
pub(crate) fn declined(configured: &str, refused: &[String]) {
    tracing::warn!(
        configured = %configured,
        refused = refused.len(),
        names = %refused.join("; "),
        "no proxy from /hosts was used; heavy commands stay on the configured address"
    );

    // As for a retry: stderr only when no subscriber listens.
    let listening = !tracing::dispatcher::get_default(
        tracing::Dispatch::is::<tracing::subscriber::NoSubscriber>,
    );
    if !listening {
        eprintln!("{}", declined_message(configured, refused));
    }
}

#[cfg(not(feature = "tracing"))]
pub(crate) fn declined(configured: &str, refused: &[String]) {
    eprintln!("{}", declined_message(configured, refused));
}

/// The message as a line of text, in its own function for tests.
fn declined_message(configured: &str, refused: &[String]) -> String {
    let named = refused
        .iter()
        .take(NAMED_REFUSALS)
        .cloned()
        .collect::<Vec<_>>()
        .join("; ");
    let rest = refused.len().saturating_sub(NAMED_REFUSALS);
    let and_more = if rest > 0 {
        format!("; and {rest} more")
    } else {
        String::new()
    };

    format!(
        "ytsaurus-client: /hosts named {} heavy {}, and none was used, \
         so heavy commands go to {configured} — which is what an installation \
         with separate proxy roles refuses. {named}{and_more}. \
         Client::with_heavy_proxies_under([…]) — YT_HEAVY_PROXY_DOMAINS — names \
         the domain they are in; Client::with_heavy_proxies_in([…]) names the \
         proxies themselves; Client::with_heavy_proxies_anywhere(true) — \
         YT_HEAVY_PROXIES_ANYWHERE=1 — takes the rule away.",
        refused.len(),
        if refused.len() == 1 {
            "proxy"
        } else {
            "proxies"
        },
    )
}

/// The stderr text, which a default build prints. The feature does not gate
/// this module, and it gates the module after this one.
#[cfg(test)]
mod message_tests {
    use super::*;

    fn unavailable() -> ClientError {
        ClientError::Cluster {
            command: "get".to_owned(),
            code: 105,
            message: "Master is not connected".to_owned(),
            raw: r#"{"code":105}"#.to_owned(),
        }
    }

    #[test]
    fn the_message_names_the_command_the_reason_the_wait_and_the_try() {
        let line = retry_message(
            "start_operation",
            &unavailable(),
            Duration::from_millis(1500),
            2,
            5,
        );

        assert!(line.contains("start_operation"), "{line}");
        // The cause makes the message useful. The message is there to
        // prevent a pause with no explanation.
        assert!(line.contains("Master is not connected"), "{line}");
        assert!(line.contains("1.5s"), "the wait is not in seconds: {line}");
        // The count is the same as the `attempt` field of the span, and in
        // that sequence. With the two exchanged, the text shows a retry
        // budget that is four times too large.
        assert!(line.contains("attempt 2 of 5"), "{line}");
    }

    #[test]
    fn the_cache_warning_names_the_path_the_refusal_and_the_way_out() {
        let denied = ClientError::Cluster {
            command: "create".to_owned(),
            code: 901,
            message: "Access denied for user \"robot\": \"write | modify_children\" \
                      permission for node //tmp/yt_wrapper/file_storage/new_cache \
                      is not allowed by any matching ACE"
                .to_owned(),
            raw: r#"{"code":901}"#.to_owned(),
        };

        let line = cache_message("//tmp/yt_wrapper/file_storage/new_cache", &denied);

        assert!(
            line.contains("//tmp/yt_wrapper/file_storage/new_cache"),
            "{line}"
        );
        // The words of the cluster. Without them, the reader cannot tell an
        // ACL refusal from a proxy that was down for a moment. Only one of
        // the two is a cause for an action.
        assert!(line.contains("Access denied"), "{line}");
        // This is the cause that the message is a warning and not silence.
        // A caller that knows only that the cache is gone can do nothing.
        // This one line tells the caller how to get the cache back.
        assert!(line.contains("Client::with_file_cache"), "{line}");
        // And the cost until then, which makes the line useful to read.
        assert!(line.contains("every launch"), "{line}");
    }

    #[test]
    fn the_cache_warning_is_owed_to_stderr_when_nothing_else_carries_it() {
        // The full message of the default build. The assertion is here and
        // not in the module after this one, because the compiler also builds
        // this module without `tracing`.
        let denied = ClientError::Cluster {
            command: "create".to_owned(),
            code: 901,
            message: "Access denied for user \"robot\"".to_owned(),
            raw: r#"{"code":901}"#.to_owned(),
        };

        let line = cache_fallback("//tmp/mine/cache", &denied)
            .expect("no subscriber is installed, so stderr is the only way to say it");

        assert!(line.contains("//tmp/mine/cache"), "{line}");
        assert!(line.contains("Access denied"), "{line}");
        assert!(line.contains("Client::with_file_cache"), "{line}");
    }

    #[test]
    fn the_declined_message_names_the_reasons_and_the_way_out() {
        let line = declined_message(
            "https://hume",
            &[
                r#""n0008-sas.hume.yt.example.net" is not under the domain of hume"#.to_owned(),
                r#""" is not a host name"#.to_owned(),
            ],
        );

        // The address that the uploads go to at this time, which is the
        // address that will refuse them.
        assert!(line.contains("https://hume"), "{line}");
        // The name that the client declined, and the cause. No other place
        // gives these two facts.
        assert!(line.contains("n0008-sas.hume.yt.example.net"), "{line}");
        assert!(line.contains("not under the domain of hume"), "{line}");
        // And the corrections: all three, because an operator gets them only
        // in this line. The second is necessary for an installation that
        // has its proxies in a second domain.
        assert!(line.contains("with_heavy_proxies_under"), "{line}");
        assert!(line.contains("with_heavy_proxies_in"), "{line}");
        assert!(line.contains("with_heavy_proxies_anywhere"), "{line}");
        // Each example makes its client with `from_env`, so the reader
        // cannot use advice that has only the Rust name.
        assert!(line.contains("YT_HEAVY_PROXY_DOMAINS"), "{line}");
        assert!(line.contains("YT_HEAVY_PROXIES_ANYWHERE"), "{line}");
    }

    #[test]
    fn a_long_refusal_list_is_counted_rather_than_recited() {
        // `/hosts` on a large installation names tens of proxies. A message
        // that gives each name is not readable in the place where it is
        // most important.
        let many: Vec<String> = (0..12)
            .map(|i| format!("{i:?} is not a host name"))
            .collect();
        let line = declined_message("https://hume", &many);

        assert!(line.contains("/hosts named 12 heavy proxies"), "{line}");
        assert!(line.contains("and 9 more"), "{line}");
        assert!(!line.contains(r#""11""#), "{line}");
    }

    #[test]
    fn the_wait_is_rounded_rather_than_spelled_out() {
        // A backoff is a float. Without rounding, it puts sixteen digits in
        // a line that a person must read quickly.
        let line = retry_message(
            "get",
            &unavailable(),
            Duration::from_nanos(1_234_567_891),
            1,
            3,
        );

        assert!(line.contains("1.2s"), "{line}");
        assert!(!line.contains("1.234"), "{line}");
    }
}

/// The data that a subscriber gets, compared with the contract of the client.
///
/// The subscriber is written in this file and is not a dependency. `tracing`
/// is the facade, `tracing-subscriber` is a second dependency, and this
/// module must have only a place for the fields.
#[cfg(all(test, feature = "tracing"))]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use crate::retry::{Repeatable, RetryPolicy};

    /// Each span and event that the subscriber got, as flat text.
    ///
    /// The level is part of the line, and that is intended. Without it, a
    /// test cannot tell a `WARN` from a `TRACE`. A retry event at a level
    /// that no filter passes is the regression that this module must
    /// prevent. No reader gets that event, and the tests pass.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl Recorder {
        fn note(&self, kind: &str, meta: &Metadata<'_>, fields: impl FnOnce(&mut Fields<'_>)) {
            let mut line = format!("{kind} {} {}", meta.level(), meta.name());
            fields(&mut Fields(&mut line));
            self.0.lock().expect("not poisoned").push(line);
        }

        fn lines(&self) -> Vec<String> {
            self.0.lock().expect("not poisoned").clone()
        }
    }

    struct Fields<'a>(&'a mut String);

    impl Visit for Fields<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write;
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }

    impl Subscriber for Recorder {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, span: &Attributes<'_>) -> Id {
            self.note("span", span.metadata(), |fields| span.record(fields));
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, values: &Record<'_>) {
            let mut line = String::from("record");
            values.record(&mut Fields(&mut line));
            self.0.lock().expect("not poisoned").push(line);
        }

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            self.note("event", event.metadata(), |fields| {
                event.record(fields);
            });
        }

        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    /// Runs `work` with a subscriber attached, and returns the lines that
    /// the subscriber collected.
    fn recorded(work: impl FnOnce()) -> Vec<String> {
        let recorder = Arc::new(Recorder::default());
        tracing::subscriber::with_default(Arc::clone(&recorder), work);
        recorder.lines()
    }

    fn unavailable() -> ClientError {
        ClientError::Cluster {
            command: "get".to_owned(),
            code: 105,
            message: "Master is not connected".to_owned(),
            raw: r#"{"code":105}"#.to_owned(),
        }
    }

    /// The command spans in `lines`, in the sequence in which they opened.
    fn spans(lines: &[String]) -> Vec<&String> {
        lines
            .iter()
            .filter(|line| line.starts_with("span INFO ytsaurus.command"))
            .collect()
    }

    #[test]
    fn an_attempt_is_a_span_naming_the_command_the_try_and_the_time() {
        // The test goes through `retry::run` and does not call `attempt`
        // directly, so the command name and the attempt number come from the
        // real call site. With a direct call, this test also passes for a
        // `run` that opens no spans. It also passes for a `run` that passes
        // a constant in the place of the command.
        let mut tries = 0;
        let lines = recorded(|| {
            crate::retry::run(
                RetryPolicy::new(3, Duration::ZERO, Duration::ZERO),
                Repeatable::Freely,
                "start_operation",
                |_| {
                    tries += 1;
                    if tries < 3 {
                        Err(unavailable())
                    } else {
                        Ok(())
                    }
                },
            )
            .expect("the third attempt succeeds");
        });

        let spans = spans(&lines);
        assert_eq!(spans.len(), 3, "one span per attempt: {lines:?}");
        for (index, span) in spans.iter().enumerate() {
            assert!(span.contains("command=start_operation"), "{span}");
            // The count starts from one and increases. An attempt number
            // that stays at 1 is the value that a command which the client
            // sends again must not report.
            assert!(span.contains(&format!("attempt={}", index + 1)), "{span}");
        }

        // Recorded at the end and not declared at the start: the time is not
        // known when the span opens.
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("elapsed_ms="))
                .count(),
            3,
            "every attempt is timed: {lines:?}"
        );
    }

    #[test]
    fn the_span_is_at_info_and_the_retry_at_warn() {
        // A subscriber filters only by level, so the levels are part of the
        // contract and not a property of the macro. No other check here
        // finds a span that changed to `TRACE`. The span keeps each field
        // that this file asserts on, and no default filter shows it.
        let lines = recorded(|| {
            crate::retry::run(
                RetryPolicy::new(2, Duration::ZERO, Duration::ZERO),
                Repeatable::Freely,
                "get",
                |_| Err::<(), _>(unavailable()),
            )
            .expect_err("nothing here succeeds");
        });

        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("span INFO ytsaurus.command")),
            "the command span is not at INFO: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("event WARN") && l.contains("retrying")),
            "the retry is not at WARN: {lines:?}"
        );
    }

    #[test]
    fn the_send_once_commands_get_a_span_of_their_own() {
        // `read_table` and `write_table` do not get to `retry::run`, because
        // the client sends them one time. Thus `http.rs` opens their spans.
        // No other test in this file finds the removal of those two
        // wrappers, and a user most wants the time of these commands.
        //
        // Nothing listens on port 1, so the two calls give an error. The
        // subscriber records an opened span for each result of the attempt.
        let transport = crate::http::Transport::new(
            "http://127.0.0.1:1",
            None,
            std::time::Duration::from_millis(200),
        );
        let params = crate::yson_build::map([("path", crate::yson_build::string("//tmp/t"))]);

        let reading = recorded(|| {
            transport
                .open(crate::http::Method::Get, "read_table", &params)
                .expect_err("nothing is listening");
        });
        assert!(
            spans(&reading)
                .iter()
                .any(|span| span.contains("command=read_table")),
            "read_table opened no span: {reading:?}"
        );

        let writing = recorded(|| {
            let mut rows: &[u8] = b"";
            transport
                .upload(crate::http::Method::Put, "write_table", &params, &mut rows)
                .expect_err("nothing is listening");
        });
        assert!(
            spans(&writing)
                .iter()
                .any(|span| span.contains("command=write_table")),
            "write_table opened no span: {writing:?}"
        );
    }

    #[test]
    fn a_retry_says_so_through_tracing_instead_of_on_stderr() {
        // With the feature on, the stderr message is an event that has the
        // same facts in fields.
        let lines = recorded(|| {
            crate::retry::run(
                RetryPolicy::new(3, Duration::ZERO, Duration::ZERO),
                Repeatable::Freely,
                "get",
                |_| Err::<(), _>(unavailable()),
            )
            .expect_err("nothing here succeeds");
        });

        let retries: Vec<&String> = lines
            .iter()
            .filter(|line| line.starts_with("event") && line.contains("retrying"))
            .collect();

        assert_eq!(retries.len(), 2, "three attempts, two retries: {lines:?}");
        assert!(retries[0].contains("command=get"), "{}", retries[0]);
        // Attempts, not retries: the same count as the span, so that a
        // reader can compare the two. With three permitted attempts, the
        // second retry says `attempt=2 of=3`. No line says `of=2` adjacent
        // to a span with an `attempt` of 3.
        assert!(retries[0].contains("attempt=1"), "{}", retries[0]);
        assert!(retries[0].contains("of=3"), "{}", retries[0]);
        assert!(retries[1].contains("attempt=2"), "{}", retries[1]);
        assert!(retries[1].contains("of=3"), "{}", retries[1]);
        assert!(
            retries[0].contains("Master is not connected"),
            "the reason is what makes the message worth having: {}",
            retries[0]
        );
    }

    #[test]
    fn the_stderr_message_survives_the_feature_being_turned_on_for_us() {
        // Cargo unifies features across the graph. Thus an unrelated
        // dependency of a launcher can set `tracing` on for this crate, and
        // that launcher installed no subscriber. If the event replaces the
        // `eprintln!`, that launcher gets no sign of a retry, and its
        // manifest does not show the cause. The fallback makes this feature
        // an addition and not a replacement.
        let fallback = || stderr_fallback("get", &unavailable(), Duration::from_secs(2), 1, 3);

        // No subscriber: no item got the event, so the line is necessary.
        let unheard = fallback().expect("nothing is listening, so stderr is the fallback");
        assert!(unheard.contains("get"), "{unheard}");
        assert!(unheard.contains("attempt 1 of 3"), "{unheard}");
        assert!(unheard.contains("Master is not connected"), "{unheard}");

        // A subscriber: the event is the message. A second copy on a
        // subscriber that writes to stderr is the noise that `quiet` stops.
        let heard = tracing::subscriber::with_default(Arc::new(Recorder::default()), fallback);
        assert_eq!(
            heard, None,
            "a subscriber is installed and the message would be printed twice"
        );
    }

    #[test]
    fn an_unusable_file_cache_is_a_warning_here_too() {
        // The fallback gives no other sign. Without the event, a deployment
        // that always uploads with no cache looks the same as a slow
        // deployment. The level is `WARN`, as for the retry event, because
        // the two say "the call completed, but not as you intended".
        let denied = ClientError::Cluster {
            command: "create".to_owned(),
            code: 901,
            message: "Access denied for user \"robot\"".to_owned(),
            raw: r#"{"code":901}"#.to_owned(),
        };

        let lines = recorded(|| cache_refused("//tmp/yt_wrapper/file_storage/new_cache", &denied));

        let warning = lines
            .iter()
            .find(|line| line.starts_with("event WARN"))
            .unwrap_or_else(|| panic!("nothing was said about the cache: {lines:?}"));
        assert!(
            warning.contains("uploading the worker uncached"),
            "{warning}"
        );
        // Which cache, and the cause, as fields. A collector can then group
        // by the path and not by a comparison with a sentence.
        assert!(
            warning.contains("cache=//tmp/yt_wrapper/file_storage/new_cache"),
            "{warning}"
        );
        assert!(warning.contains("Access denied"), "{warning}");

        // And one time only. The event has all that the stderr line has.
        // Thus, without this rule, a subscriber that writes to stderr prints
        // the warning two times. `stderr_fallback` obeys the same rule for a
        // retry.
        assert_eq!(
            tracing::subscriber::with_default(Arc::new(Recorder::default()), || cache_fallback(
                "//tmp/yt_wrapper/file_storage/new_cache",
                &denied
            )),
            None,
            "a subscriber is installed and the warning would be printed twice"
        );
    }

    #[test]
    fn a_declined_hosts_answer_is_a_warning_with_the_names_in_it() {
        // The one message of this client that is not about a retry, and the
        // client gives it one time for each client. It is for a `/hosts`
        // answer that the client refused fully. Without the message, that
        // looks the same as a cluster with no heavy proxies, until a control
        // proxy refuses an upload after a long time.
        let lines = recorded(|| {
            declined(
                "https://hume",
                &[r#""n0008-sas.hume.yt.example.net" is not under the domain of hume"#.to_owned()],
            );
        });

        let warning = lines
            .iter()
            .find(|line| line.starts_with("event WARN"))
            .unwrap_or_else(|| panic!("no warning was emitted: {lines:?}"));

        assert!(warning.contains("configured=https://hume"), "{warning}");
        assert!(warning.contains("refused=1"), "{warning}");
        assert!(
            warning.contains("n0008-sas.hume.yt.example.net"),
            "the names are the whole point of the event: {warning}"
        );
    }

    #[test]
    fn a_quiet_policy_is_quiet_in_this_spelling_too() {
        // A job must have this muting. Its stderr is the diagnostic buffer
        // of the cluster, which has a limit, and a subscriber in a job
        // usually writes to it. The path of the message through `tracing`
        // must not go around the mute.
        let policy = RetryPolicy::new(3, Duration::ZERO, Duration::ZERO);

        let attempt_it = |policy: RetryPolicy| {
            recorded(move || {
                crate::retry::run(policy, Repeatable::Freely, "get", |_| {
                    Err::<(), _>(unavailable())
                })
                .expect_err("nothing here succeeds");
            })
        };

        assert!(
            !attempt_it(policy.quiet())
                .iter()
                .any(|line| line.contains("retrying")),
            "a quiet policy announced its retries"
        );
        assert!(
            attempt_it(policy.loud())
                .iter()
                .any(|line| line.contains("retrying")),
            "a loud policy said nothing"
        );

        // Quiet applies to the message, not to the attempts. The spans stay,
        // and a collector wants them in the two conditions.
        assert!(
            attempt_it(policy.quiet())
                .iter()
                .filter(|line| line.starts_with("span INFO ytsaurus.command"))
                .count()
                == 3,
            "a quiet policy stopped opening spans"
        );
    }
}
