//! The result of a request that gets a redirect.
//!
//! A control proxy answers a heavy read with a cross-host `307` that names a
//! heavy proxy. A client that accepts that redirect sends the request without
//! the `Authorization` header. Then the cluster reports `Client is missing
//! credentials` about a correct token.
//!
//! The client does the redirects itself. It accepts a redirect on the same
//! origin with the token, the method and the body. Thus a `POST create` that
//! gets a `301` from a balancer arrives as a `POST create`. For a redirect to a
//! different origin, the client holds back the token and the data of the
//! request, each independently. A `write_table` without a token does not send
//! its rows to the host that a `Location` names. A body of zero length is not
//! data, so a command without a body goes.
//!
//! The client refuses a redirect of a streamed body, which it cannot send two
//! times, for each target. Ten hops and the timeout of the command, which the
//! hops share, are the limits of the chain.
//!
//! The local cluster has one proxy and redirects nothing, so the stubs in this
//! file are in-process. One stub redirects. The other stub is a substitute for
//! the host that the redirect names. It answers `Client is missing credentials`
//! and, in most tests, no request must get to it.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ytsaurus_client::{Client, ClientError, RedirectRefusal, RetryPolicy};

/// A listener that answers each request with `reply` and keeps a record of the
/// requests.
fn stub(reply: String) -> (String, Arc<Mutex<Vec<String>>>) {
    stub_answering(vec![reply])
}

/// As [`stub`], but it answers with `replies` in sequence and then uses the
/// last reply again.
fn stub_answering(replies: Vec<String>) -> (String, Arc<Mutex<Vec<String>>>) {
    stub_answering_after(Duration::ZERO, replies)
}

/// As [`stub_answering`], but it waits for `delay` before each answer.
///
/// The thread is detached, not joined: many tests prove that no client
/// connected. The thread stops with the test process.
///
/// The stub keeps a connection open, because the client does. No reply has
/// `Connection: close`, so `ureq` keeps the socket in the pool. `ureq` uses the
/// socket again for the next request to the same origin, and that includes the
/// second hop of a same-origin redirect. A stub that goes back to `accept`
/// after one answer closes that socket while the client uses it. Then the hop
/// gets `Connection reset by peer` when the client is slower than the stub.
///
/// One thread for each connection: a client can open a second connection while
/// it holds the first. If the stub serves them one after the other, the second
/// connection waits for [`STUB_PATIENCE`] and then forever.
fn stub_answering_after(
    delay: Duration,
    replies: Vec<String>,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = listener.local_addr().expect("has an address");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    let replies = Arc::new(replies);
    // Shared, so that request number n gets reply number n for all connections.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let replies = Arc::clone(&replies);
            let recorded = Arc::clone(&recorded);
            let answered = Arc::clone(&answered);

            std::thread::spawn(move || {
                // A client that stops in the middle of a request must not make
                // the suite hang.
                stream.set_read_timeout(Some(STUB_PATIENCE)).ok();
                let mut reader = BufReader::new(stream.try_clone().expect("clones"));

                loop {
                    let request = read_request(&mut reader);
                    // The client closed its end.
                    if request.trim().is_empty() {
                        break;
                    }

                    let nth = answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let reply = &replies[nth.min(replies.len() - 1)];
                    // The stub records the request before the reply. Thus
                    // assertions after the call returns do not race with the
                    // record.
                    recorded.lock().expect("not poisoned").push(request);
                    std::thread::sleep(delay);
                    if stream.write_all(reply.as_bytes()).is_err() {
                        break;
                    }
                    stream.flush().ok();
                }
            });
        }
    });

    (format!("http://{address}"), seen)
}

/// The time that the stub waits for a request that does not continue to arrive.
const STUB_PATIENCE: Duration = Duration::from_secs(10);

/// Reads one full request, head and body, and only then returns.
///
/// An answer to a body that the client continues to write closes the connection
/// while the client uses it. Then the client gets `EPIPE` and not the reply. A
/// small `Content-Length` body goes into the socket buffer and has no problem.
/// The client writes a chunked body, which `write_table_rows` sends, while it
/// makes the body. With a chunked body, a Linux runner is slower than the stub
/// and macOS is not. Thus the stub reads the two framings to the end, which
/// also records if the rows arrived.
fn read_request(reader: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) if line == "\r\n" => break,
            Ok(_) => head.push_str(&line),
            Err(_) => break,
        }
    }

    let header = |name: &str| {
        head.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_owned())
    };

    let body = if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        read_chunked(reader)
    } else {
        let length = header("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            body.clear();
        }
        body
    };

    format!("{head}\r\n{}", String::from_utf8_lossy(&body))
}

/// Drains a chunked body to its last chunk, which has a length of zero.
///
/// Stops on data that it cannot parse, so that the test does not hang.
fn read_chunked(reader: &mut BufReader<TcpStream>) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        // `size[;extension]`, in hex.
        let size = line.trim().split(';').next().unwrap_or("");
        let Ok(size) = usize::from_str_radix(size, 16) else {
            break;
        };
        if size == 0 {
            // The trailer section, which is empty in practice, ends at an empty
            // line.
            loop {
                let mut end = String::new();
                match reader.read_line(&mut end) {
                    Ok(0) | Err(_) => break,
                    Ok(_) if end == "\r\n" => break,
                    Ok(_) => {}
                }
            }
            break;
        }

        let mut chunk = vec![0; size];
        if reader.read_exact(&mut chunk).is_err() {
            break;
        }
        body.extend_from_slice(&chunk);
        // The CRLF that closes the chunk.
        if reader.read_exact(&mut [0; 2]).is_err() {
            break;
        }
    }
    body
}

/// The answer of a control proxy to a heavy read: a redirect to a different
/// host.
fn redirect_to(location: &str) -> String {
    redirect_with(307, "Temporary Redirect", location, "")
}

/// A redirect with the given status, and with more headers if `extra` has them.
fn redirect_with(status: u16, reason: &str, location: &str, extra: &str) -> String {
    format!(
        "HTTP/1.1 {status} {reason}\r\nLocation: {location}\r\n{extra}Content-Length: 0\r\n\r\n"
    )
}

/// The answer of the heavy proxy to a request that arrived without its token.
fn missing_credentials() -> String {
    let error = r#"{"code":111,"message":"Client is missing credentials"}"#;
    format!("HTTP/1.1 401 Unauthorized\r\nX-YT-Error: {error}\r\nContent-Length: 0\r\n\r\n")
}

/// A usual `exists` answer, for the stub that a request is permitted to get to.
fn exists_answer() -> String {
    let body = r#"{"value"=%true}"#;
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/x-yt-yson-text\r\n\r\n{body}",
        body.len()
    )
}

/// The answer of a proxy to a write, or to the `GET` with no body that replaced
/// the write.
fn empty_answer() -> String {
    let body = "{}";
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/x-yt-yson-text\r\n\r\n{body}",
        body.len()
    )
}

fn heads(seen: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    seen.lock().expect("not poisoned").clone()
}

#[test]
fn a_redirected_read_goes_nowhere_and_says_where_it_was_sent() {
    // `read_table` to a control proxy that answers 307 and names a heavy proxy
    // on a different host.
    let (data_proxy, data_seen) = stub(missing_credentials());
    let target = format!("{data_proxy}/api/v4/read_table?path=//tmp/t");
    let (control_proxy, control_seen) = stub(redirect_to(&target));

    let client =
        Client::with_token(&control_proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client
        .read_table("//tmp/t")
        .expect_err("a redirect carrying credentials is refused");

    let ClientError::Redirected {
        status, location, ..
    } = &error
    else {
        panic!("a refused redirect must not arrive as anything else: {error:?}");
    };
    assert_eq!(*status, 307);
    assert_eq!(location, &target, "the caller is not told where it pointed");

    // The token went to the proxy that the caller named, and to no other host.
    // A bearer token does not go with a `Location` to a host that no one
    // selected.
    let asked = heads(&control_seen);
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(
        asked[0].starts_with("GET /api/v4/read_table"),
        "{}",
        asked[0]
    );
    assert!(
        asked[0].to_lowercase().contains("authorization: oauth"),
        "{}",
        asked[0]
    );
    assert!(
        heads(&data_seen).is_empty(),
        "the request followed the redirect: {:?}",
        heads(&data_seen)
    );
}

#[test]
fn the_message_points_at_the_redirect_and_not_at_the_token() {
    // `cluster error 111: Client is missing credentials` sends a user to
    // examine a token that is not incorrect. The message names the redirect.
    let (data_proxy, _) = stub(missing_credentials());
    let target = format!("{data_proxy}/api/v4/read_table");
    let (control_proxy, _) = stub(redirect_to(&target));

    let client =
        Client::with_token(&control_proxy, "secret-token").with_retries(RetryPolicy::none());
    let message = client
        .read_table("//tmp/t")
        .expect_err("refused")
        .to_string();

    assert!(message.contains("307"), "{message}");
    assert!(message.contains("redirected to"), "{message}");
    assert!(message.contains(&target), "{message}");
    // Not `111` alone: the ephemeral port of the target can contain it.
    assert!(
        !message.contains("missing credentials") && !message.contains("cluster error 111"),
        "the failure is still being blamed on the token: {message}"
    );
    // The fact that the client knows, not a decision about the token.
    assert!(
        message.contains("was not sent to the host that answered"),
        "{message}"
    );
    // And what to do as an alternative.
    assert!(message.contains("heavy proxy"), "{message}");
}

#[test]
fn a_redirected_light_command_is_not_sent_to_a_heavy_proxy() {
    // `create` is not a heavy command, so the message does not send its
    // caller to a heavy proxy.
    let (elsewhere, elsewhere_seen) = stub(missing_credentials());
    let (proxy, _) = stub(redirect_to(&format!("{elsewhere}/api/v4/create")));

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    let message = client
        .create("map_node", "//tmp/thing")
        .expect_err("refused")
        .to_string();

    assert!(message.contains("redirected to"), "{message}");
    assert!(
        !message.contains("heavy proxy"),
        "a light command was told to go to a heavy proxy: {message}"
    );
    assert!(heads(&elsewhere_seen).is_empty(), "{message}");
}

#[test]
fn a_redirect_is_read_before_the_clusters_own_error() {
    // The client reports a redirect that also has `X-YT-Error` (code 111 in
    // this test) as a refused redirect, not as the error of the cluster.
    let error = r#"{"code":111,"message":"Client is missing credentials"}"#;
    let (elsewhere, elsewhere_seen) = stub(missing_credentials());
    let target = format!("{elsewhere}/api/v4/read_table");
    let (proxy, _) = stub(redirect_with(
        307,
        "Temporary Redirect",
        &target,
        &format!("X-YT-Error: {error}\r\n"),
    ));

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client.read_table("//tmp/t").expect_err("refused");

    assert!(
        matches!(
            &error,
            ClientError::Redirected {
                refusal: RedirectRefusal::Credentials,
                location,
                ..
            } if location == &target
        ),
        "the cluster's error header was read first: {error:?}"
    );
    assert!(heads(&elsewhere_seen).is_empty(), "{error:?}");
}

#[test]
fn a_302_is_refused_like_a_307() {
    // A balancer sends 301 and 302, and also the 307 of heavy routing. The
    // client refuses them all equally.
    let (elsewhere, elsewhere_seen) = stub(exists_answer());
    let target = format!("{elsewhere}/api/v4/exists");
    let (proxy, _) = stub(redirect_with(302, "Found", &target, ""));

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client.exists("//tmp").expect_err("refused");

    assert!(
        matches!(&error, ClientError::Redirected { status: 302, .. }),
        "{error:?}"
    );
    assert!(heads(&elsewhere_seen).is_empty(), "the token was forwarded");
}

#[test]
fn a_redirect_that_stays_on_the_host_is_followed_with_the_token() {
    // A balancer that makes its own paths canonical sends a relative `Location`
    // back to itself. That host gets the token without the redirect, so the
    // client accepts the redirect.
    let (proxy, seen) = stub_answering(vec![
        redirect_with(301, "Moved Permanently", "/api/v4/exists?path=//tmp", ""),
        exists_answer(),
    ]);

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    assert_eq!(client.exists("//tmp").ok(), Some(true));

    let asked = heads(&seen);
    assert_eq!(asked.len(), 2, "the redirect was not followed: {asked:?}");
    for head in &asked {
        assert!(
            head.to_lowercase().contains("authorization: oauth"),
            "the token was dropped on a host it was already addressed to: {head}"
        );
    }
    assert!(asked[1].starts_with("GET /api/v4/exists"), "{}", asked[1]);
}

#[test]
fn a_redirect_that_never_arrives_anywhere_is_a_loop_and_not_a_route() {
    // The client refuses a balancer that points at itself after `MAX_REDIRECTS`
    // (ten) hops. It does not accept redirects until the deadline of the
    // command (two minutes by default).
    //
    // Without the limit, nothing hangs. Measured with a larger `MAX_REDIRECTS`:
    // the stub stops after approximately eight seconds and the run fails with
    // `Peer disconnected`. That failure shows a missing limit, not an unstable
    // stub.
    let (proxy, seen) = stub(redirect_with(
        301,
        "Moved Permanently",
        "/api/v4/exists?path=//tmp",
        "",
    ));

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client.exists("//tmp").expect_err("a loop is refused");

    assert!(
        matches!(
            &error,
            ClientError::Redirected {
                refusal: RedirectRefusal::TooMany,
                ..
            }
        ),
        "{error:?}"
    );
    // Ten hops, and the request that started them.
    assert_eq!(heads(&seen).len(), 11);
}

#[test]
fn a_buffered_write_is_sent_again_rather_than_emptied() {
    // A redirect that changes the PUT into a GET and drops the body makes
    // `write_table` return `Ok(())` with no rows written. On the same origin
    // the client sends the same method and rows again. The client refuses a
    // redirect to a different origin (the next test).
    let (proxy, seen) = stub_answering(vec![
        redirect_with(307, "Temporary Redirect", "/api/v4/write_table", ""),
        empty_answer(),
    ]);

    let client = Client::new(&proxy).with_retries(RetryPolicy::none());
    client
        .write_table("//tmp/t", b"{a=1};")
        .expect("the rows are sent again rather than dropped");

    let asked = heads(&seen);
    assert_eq!(asked.len(), 2, "the redirect was not followed: {asked:?}");
    for head in &asked {
        assert!(
            head.starts_with("PUT /api/v4/write_table"),
            "the method did not survive the hop: {head}"
        );
        assert!(
            head.ends_with("{a=1};"),
            "the rows were dropped on the way: {head}"
        );
    }
}

#[test]
fn a_buffered_write_does_not_take_the_rows_to_another_host() {
    // With no token and rows that the client can send again, only the data rule
    // applies. Without the data rule, a `Location` header sends the contents of
    // a table to the host that it names.
    let (elsewhere, elsewhere_seen) = stub(empty_answer());
    let (proxy, proxy_seen) = stub(redirect_with(
        302,
        "Found",
        &format!("{elsewhere}/api/v4/write_table"),
        "",
    ));

    let client = Client::new(&proxy).with_retries(RetryPolicy::none());
    let error = client
        .write_table("//tmp/t", b"{a=1};")
        .expect_err("rows do not cross an origin on a header's say-so");

    assert!(
        matches!(
            &error,
            ClientError::Redirected {
                refusal: RedirectRefusal::Payload,
                status: 302,
                ..
            }
        ),
        "{error:?}"
    );
    // A question to the second stub: the bytes did not arrive.
    assert!(
        heads(&elsewhere_seen).is_empty(),
        "the rows went to a host nobody named: {:?}",
        heads(&elsewhere_seen)
    );
    assert_eq!(heads(&proxy_seen).len(), 1);
}

#[test]
fn a_bodiless_post_may_still_cross_an_origin() {
    // The data rule is about data, not bodies. A command with no payload, which
    // is most of API v4, sends `Content-Length: 0` and gives no data to the
    // host. Thus a client without a token accepts the redirect.
    let (elsewhere, elsewhere_seen) = stub(empty_answer());
    let (proxy, _) = stub(redirect_with(
        307,
        "Temporary Redirect",
        &format!("{elsewhere}/api/v4/create"),
        "",
    ));

    let client = Client::new(&proxy).with_retries(RetryPolicy::none());
    client
        .create("map_node", "//tmp/thing")
        .expect("an empty body has nothing to give away");

    let followed = heads(&elsewhere_seen);
    assert_eq!(followed.len(), 1, "the redirect was not followed");
    assert!(
        followed[0].starts_with("POST /api/v4/create"),
        "{}",
        followed[0]
    );
    assert!(
        !followed[0].to_lowercase().contains("authorization:"),
        "there was no token to send: {}",
        followed[0]
    );
}

#[test]
fn a_streamed_write_is_refused_because_it_cannot_be_sent_twice() {
    // `write_table_rows` encodes while it sends. When the `3xx` arrives, the
    // client sent a part of the body and cannot go back, so it sends nothing to
    // the next host.
    //
    // The test has sufficient rows that the body cannot stay in a socket
    // buffer. The test passes only if `read_request` reads the full chunked
    // body before it replies. If not, `ureq` reports a broken pipe and not the
    // refusal.
    let (elsewhere, elsewhere_seen) = stub(empty_answer());
    let (proxy, _) = stub(redirect_with(
        307,
        "Temporary Redirect",
        &format!("{elsewhere}/api/v4/write_table"),
        "",
    ));

    let client = Client::new(&proxy).with_retries(RetryPolicy::none());
    let error = client
        .write_table_rows(
            "//tmp/t",
            (0..200_000).map(|i| BTreeMap::from([("a", i as i64)])),
        )
        .expect_err("a body that cannot be replayed is refused");

    assert!(
        matches!(
            &error,
            ClientError::Redirected {
                refusal: RedirectRefusal::Body,
                status: 307,
                ..
            }
        ),
        "{error:?}"
    );
    // The given cause is the stream, not a method or a missing body.
    let message = error.to_string();
    assert!(message.contains("read as it is sent"), "{message}");
    assert!(
        heads(&elsewhere_seen).is_empty(),
        "the rows were dropped on the way: {:?}",
        heads(&elsewhere_seen)
    );
}

#[test]
fn a_bodiless_post_follows_a_canonicalising_balancer() {
    // The client accepts a same-origin redirect of a POST with no body, and
    // does not refuse it as `RedirectRefusal::Body`: the head has
    // `content-length: 0`. A `307` keeps the method and the body by definition.
    let (proxy, seen) = stub_answering(vec![
        redirect_with(307, "Temporary Redirect", "/api/v4/create", ""),
        empty_answer(),
    ]);

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    client
        .create("map_node", "//tmp/thing")
        .expect("a bodiless POST has nothing to lose to a redirect");

    let asked = heads(&seen);
    assert_eq!(asked.len(), 2, "the redirect was not followed: {asked:?}");
    for head in &asked {
        assert!(
            head.starts_with("POST /api/v4/create"),
            "the command's verb did not survive the hop: {head}"
        );
        // There is no body, on the two hops.
        assert!(head.to_lowercase().contains("content-length: 0"), "{head}");
        // The same origin, so the token goes.
        assert!(
            head.to_lowercase().contains("authorization: oauth"),
            "{head}"
        );
    }
}

#[test]
fn a_redirected_streaming_read_goes_nowhere() {
    // `read_table_streaming` configures the request again (the override of the
    // streaming timeout). Thus it inherits the redirect policy and does not
    // give it. A `max_redirects` in that override leaks the token only in this
    // path.
    let (data_proxy, data_seen) = stub(missing_credentials());
    let target = format!("{data_proxy}/api/v4/read_table?path=//tmp/t");
    let (control_proxy, control_seen) = stub(redirect_to(&target));

    let client =
        Client::with_token(&control_proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client
        .read_table_streaming("//tmp/t")
        .expect_err("a redirect carrying credentials is refused");

    assert!(
        matches!(&error, ClientError::Redirected { location, .. } if location == &target),
        "{error:?}"
    );
    assert_eq!(heads(&control_seen).len(), 1);
    assert!(
        heads(&data_seen).is_empty(),
        "the streaming read followed the redirect: {:?}",
        heads(&data_seen)
    );
}

#[test]
fn a_redirected_job_input_goes_nowhere() {
    // The other request that the streaming override makes.
    let (data_proxy, data_seen) = stub(missing_credentials());
    let target = format!("{data_proxy}/api/v4/get_job_input");
    let (control_proxy, _) = stub(redirect_to(&target));

    let client =
        Client::with_token(&control_proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client
        .get_job_input("1-2-3-4", "5-6-7-8")
        .expect_err("a redirect carrying credentials is refused");

    assert!(
        matches!(&error, ClientError::Redirected { location, .. } if location == &target),
        "{error:?}"
    );
    assert!(
        heads(&data_seen).is_empty(),
        "the job input followed the redirect: {:?}",
        heads(&data_seen)
    );
}

#[test]
fn the_hosts_lookup_refuses_a_redirect_too() {
    // `/hosts` makes its own request and sends the token, so it also refuses a
    // cross-origin redirect.
    let (elsewhere, elsewhere_seen) = stub(missing_credentials());
    let target = format!("{elsewhere}/hosts");
    let (proxy, _) = stub(redirect_to(&target));

    let client = Client::with_token(&proxy, "secret-token").with_retries(RetryPolicy::none());
    let error = client.heavy_proxy().expect_err("refused");

    assert!(
        matches!(&error, ClientError::Redirected { location, .. } if location == &target),
        "{error:?}"
    );
    assert!(heads(&elsewhere_seen).is_empty(), "the token was forwarded");
}

/// A proxy that redirects to itself, slowly.
///
/// Each hop uses `HOP`, and the deadline is the deadline of the command, so a
/// chain of hops shares one budget.
const HOP: Duration = Duration::from_millis(300);
/// Less than two hops, so a second hop cannot complete in it.
const BUDGET: Duration = Duration::from_millis(400);
/// Much more than the budget and much less than the 3.3 s of eleven hops.
const PATIENCE: Duration = Duration::from_millis(1_500);

#[test]
fn a_redirect_chain_spends_the_commands_timeout_and_not_one_each() {
    // `with_timeout` is end to end for a buffered command. A new timeout for
    // each hop permits eleven times that value (docs/protocol-reference.md,
    // *Redirects*).
    let (proxy, seen) = stub_answering_after(
        HOP,
        vec![redirect_with(
            301,
            "Moved Permanently",
            "/api/v4/exists?path=//tmp",
            "",
        )],
    );

    let client = Client::with_token(&proxy, "secret-token")
        .with_retries(RetryPolicy::none())
        .with_timeout(BUDGET);

    let started = Instant::now();
    let error = client.exists("//tmp").expect_err("the budget runs out");
    let took = started.elapsed();

    assert!(
        took < PATIENCE,
        "the command outlived its own timeout: {took:?} against a {BUDGET:?} budget, \
         {} requests",
        heads(&seen).len()
    );
    // Reported as a timeout, not as a redirect refusal.
    let message = error.to_string();
    assert!(
        message.contains("timeout"),
        "the deadline was reported as something else: {message}"
    );
}

#[test]
fn the_hosts_lookup_shares_one_budget_across_its_hops_too() {
    // `/hosts` makes its own request and does its own redirects, with the same
    // one budget.
    let (proxy, _) = stub_answering_after(
        HOP,
        vec![redirect_with(301, "Moved Permanently", "/hosts", "")],
    );

    let client = Client::with_token(&proxy, "secret-token")
        .with_retries(RetryPolicy::none())
        .with_timeout(BUDGET);

    let started = Instant::now();
    let error = client.heavy_proxy().expect_err("the budget runs out");
    let took = started.elapsed();

    assert!(took < PATIENCE, "{took:?} against a {BUDGET:?} budget");
    assert!(error.to_string().contains("timeout"), "{error}");
}

#[test]
fn a_client_with_no_token_still_follows_a_redirect() {
    // The refusal is about credentials, not redirects: a request with no token
    // and no data accepts a cross-origin redirect.
    let (elsewhere, elsewhere_seen) = stub(exists_answer());
    let target = format!("{elsewhere}/api/v4/exists");
    let (proxy, proxy_seen) = stub(redirect_to(&target));

    let client = Client::new(&proxy).with_retries(RetryPolicy::none());
    assert_eq!(client.exists("//tmp").ok(), Some(true));

    assert_eq!(heads(&proxy_seen).len(), 1);
    let followed = heads(&elsewhere_seen);
    assert_eq!(
        followed.len(),
        1,
        "the redirect was not followed: {followed:?}"
    );
    assert!(
        !followed[0].to_lowercase().contains("authorization:"),
        "there was no token to send: {}",
        followed[0]
    );
}
