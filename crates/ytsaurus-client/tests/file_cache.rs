//! The behavior of a cached upload when the caller cannot write to the cache.
//!
//! A local Docker cluster runs as `root`: each path is writable and no command
//! gets `Access denied`. Thus the cluster in these tests is an in-process
//! socket that answers each command as the test tells it. The tests examine the
//! sequence of commands: which command the cluster refused, and what the client
//! did next.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ytsaurus_client::{Client, ClientError, RetryPolicy};

/// The default cache, which is the path that an installation manages.
const CACHE: &str = "//tmp/yt_wrapper/file_storage/new_cache";

/// The location of a cached file. Its name is its hash, and it is in a fan-out
/// directory. It is not at the location of the upload.
const IN_THE_CACHE: &str = "//tmp/yt_wrapper/file_storage/new_cache/ab/abcdef";

/// A cache miss. The cluster writes it as an empty string, not as an error or
/// an entity.
const MISS: &str = r#""""#;

// ------------------------------------------------------------------ the tests

#[test]
fn a_cache_the_installation_keeps_to_itself_still_launches_the_worker() {
    // An operator can manage `//tmp/yt_wrapper/file_storage` and make it
    // read-only for an ordinary user. Then the cluster refuses the `create` on
    // a miss. The cache is an optimization: the client uploads the worker to a
    // path that is not in the cache.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        // Each write into the cache. The test does not set which write the
        // client tries first.
        _ if sent.mentions(CACHE) => Answer::Denied,
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("managed");
    let uploaded = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect("a cache that refuses this caller is not a failed upload");

    assert!(
        uploaded.uploaded,
        "the fallback is an upload, and says so: {uploaded:?}"
    );
    // `uploaded` is true on the two paths. `cached` tells a caller not to
    // delete the path after the operation, because a cached path is the shared
    // entry.
    assert!(
        !uploaded.cached,
        "the fallback claims the cache took it: {uploaded:?}"
    );
    assert!(
        !uploaded.path.starts_with(CACHE) && uploaded.path.starts_with("//tmp/"),
        "the worker went somewhere the caller cannot write: {}",
        uploaded.path
    );
    // `CachedFile::name` comes from the file, not from the location of the
    // upload.
    assert_eq!(uploaded.name, "managed");

    let sent = cluster.sent();
    assert_eq!(
        commands(&sent),
        [
            "get_file_from_cache",
            "create",
            "create",
            "write_file",
            "set"
        ],
        "the lookup, the refused cache directory, then a plain upload: {sent:?}"
    );
    // The client stopped at the first refusal: it wrote no staging node in the
    // cache and moved nothing into the cache.
    assert!(
        !sent.iter().any(|s| s.command == "put_file_to_cache"),
        "the cache was still asked to take the file: {sent:?}"
    );
    for wrote in sent.iter().filter(|s| s.command == "write_file") {
        assert!(
            wrote.mentions(&uploaded.path) && !wrote.mentions(CACHE),
            "the bytes went into the cache after all: {wrote:?}"
        );
    }
}

#[test]
fn a_refusal_the_cluster_wrapped_is_still_the_cache_refusing() {
    // An outer error is frequently a category (`Error creating node`) with the
    // cause in `inner_errors`. The client looks for the refusal code in all of
    // the error document, as the other error classifiers of the crate do. This
    // stub puts the code one level down.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        _ if sent.mentions(CACHE) => Answer::DeniedInside,
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("wrapped");
    let uploaded = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect("a refusal one level down is the same refusal");

    assert!(!uploaded.cached, "{uploaded:?}");
    assert_eq!(
        commands(&cluster.sent()),
        [
            "get_file_from_cache",
            "create",
            "create",
            "write_file",
            "set"
        ],
        "the wrapped refusal was reported rather than fallen back from: {:?}",
        cluster.sent()
    );
}

#[test]
fn a_cache_that_takes_the_bytes_and_refuses_the_handover_falls_back_too() {
    // The cluster refuses `put_file_to_cache` after the client wrote the full
    // binary to the staging node. The client uploads the binary again to a path
    // that is not in the cache, and the launch continues.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        "put_file_to_cache" => Answer::Denied,
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("handover");
    let uploaded = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect("a handover the cache refuses is not a failed upload");

    assert!(
        !uploaded.path.starts_with(CACHE),
        "the path is the cache's, and the cache refused it: {}",
        uploaded.path
    );
    assert!(
        uploaded.uploaded && !uploaded.cached,
        "the bytes went up and the cache did not keep them: {uploaded:?}"
    );

    let sent = cluster.sent();
    assert_eq!(
        commands(&sent),
        [
            "get_file_from_cache",
            "create",
            "create",
            "write_file",
            "set",
            "put_file_to_cache",
            // The client removes the staging node in the two cases. The cache
            // expiry removes only the entries of the cache, not a node that
            // stays next to them.
            "remove",
            "create",
            "write_file",
            "set",
        ],
        "{sent:?}"
    );

    let writes: Vec<&Sent> = sent.iter().filter(|s| s.command == "write_file").collect();
    assert_eq!(writes.len(), 2, "the bytes are sent twice: {sent:?}");
    assert!(writes[0].mentions(CACHE), "{:?}", writes[0]);
    assert!(
        writes[1].mentions(&uploaded.path) && !writes[1].mentions(CACHE),
        "the second upload went back into the cache: {:?}",
        writes[1]
    );
}

#[test]
fn a_cluster_that_allows_the_cache_still_uses_it() {
    // The path that CI clusters use. A fallback that starts on each answer
    // passes the tests above and stops the use of the cache for all users.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        "put_file_to_cache" => Answer::Body(format!("{IN_THE_CACHE:?}")),
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("ordinary");
    let uploaded = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect("uploads");

    assert_eq!(uploaded.path, IN_THE_CACHE);
    // Only on this path, `uploaded` and `cached` are true together.
    assert!(uploaded.uploaded && uploaded.cached, "{uploaded:?}");

    let sent = cluster.sent();
    assert_eq!(
        commands(&sent),
        [
            "get_file_from_cache",
            "create",
            "create",
            "write_file",
            "set",
            "put_file_to_cache",
            "remove",
            // The executable bit. The client sets it on the cached node, not on
            // the written node, so that the job can exec the file.
            "set",
        ],
        "{sent:?}"
    );
    assert!(
        sent.last()
            .expect("something was sent")
            .mentions(IN_THE_CACHE),
        "the last thing done is to the cached node: {sent:?}"
    );
    for wrote in sent.iter().filter(|s| s.command == "write_file") {
        assert!(wrote.mentions(CACHE), "an upload left the cache: {wrote:?}");
    }
}

#[test]
fn a_cache_hit_uploads_nothing_and_falls_back_to_nothing() {
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(format!("{IN_THE_CACHE:?}")),
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("hit");
    let uploaded = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect("finds it");

    assert_eq!(uploaded.path, IN_THE_CACHE);
    assert!(!uploaded.uploaded, "a hit uploaded something: {uploaded:?}");
    // The client sent nothing, and the file is the file of the cache: `cached`
    // must not only be a copy of `uploaded`.
    assert!(uploaded.cached, "a hit is not cached: {uploaded:?}");
    assert_eq!(commands(&cluster.sent()), ["get_file_from_cache"]);
}

#[test]
fn a_create_that_failed_for_some_other_reason_is_not_a_cache_to_give_up_on() {
    // A resolve error is not a permission error, and an upload to a different
    // path does not correct it. A fallback on each failed `create` hides the
    // error.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        "create" => Answer::Failed(500, "Error resolving path //tmp/yt_wrapper"),
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("resolve");
    let error = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect_err("a resolve error is the caller's to hear about");

    assert!(
        matches!(&error, ClientError::Cluster { code: 500, command, .. } if command == "create"),
        "{error:?}"
    );
    // The stub refuses each `create`, also the `create` of the fallback. Thus a
    // client that uses the fallback on each failed `create` gets the same
    // error. Only the absence of the second `create` shows the difference.
    assert_eq!(
        commands(&cluster.sent()),
        ["get_file_from_cache", "create"],
        "the failure was carried on from rather than reported: {:?}",
        cluster.sent()
    );
}

#[test]
fn an_access_denied_that_is_not_the_caches_is_not_swallowed() {
    // A 901 on `write_file` to a node that this caller made immediately before
    // is not a refusal of the cache. A fallback uploads two times and hides the
    // first error.
    let cluster = cluster(|sent| match sent.command.as_str() {
        "get_file_from_cache" => Answer::Body(MISS.to_owned()),
        "write_file" => Answer::Denied,
        _ => Answer::Body("{}".to_owned()),
    });

    let worker = worker_file("denied-write");
    let error = cluster
        .client()
        .upload_worker_cached(&worker)
        .expect_err("a denial that is not about the cache is still a denial");

    assert!(
        matches!(&error, ClientError::Cluster { code: 901, command, .. } if command == "write_file"),
        "{error:?}"
    );

    let sent = cluster.sent();
    assert_eq!(
        sent.iter().filter(|s| s.command == "write_file").count(),
        1,
        "the refused upload was tried again somewhere else: {sent:?}"
    );
    assert!(
        !sent
            .iter()
            .any(|s| s.command == "create" && !s.mentions(CACHE)),
        "a fallback upload was started outside the cache: {sent:?}"
    );
}

/// Set in the copy of this test binary that
/// [`a_refused_cache_is_announced_on_stderr`] starts.
const ANNOUNCING: &str = "YTSAURUS_CLIENT_TEST_ANNOUNCING";

#[test]
fn a_refused_cache_is_announced_on_stderr() {
    if std::env::var_os(ANNOUNCING).is_some() {
        let cluster = cluster(|sent| match sent.command.as_str() {
            "get_file_from_cache" => Answer::Body(MISS.to_owned()),
            _ if sent.mentions(CACHE) => Answer::Denied,
            _ => Answer::Body("{}".to_owned()),
        });
        let uploaded = cluster
            .client()
            .upload_worker_cached(worker_file("announced"))
            .expect("a cache that refuses this caller is not a failed upload");
        assert!(!uploaded.cached, "{uploaded:?}");
        return;
    }

    // The harness captures the text that a test prints. Thus the test reads the
    // warning from a second run of this binary, with a filter for this test and
    // a pipe as stderr. This process installs no subscriber, so a `tracing`
    // build also prints the warning.
    let child = std::process::Command::new(std::env::current_exe().expect("has a path"))
        .args([
            "a_refused_cache_is_announced_on_stderr",
            "--exact",
            "--nocapture",
        ])
        .env(ANNOUNCING, "1")
        .output()
        .expect("runs");
    let stdout = String::from_utf8_lossy(&child.stdout);
    let stderr = String::from_utf8_lossy(&child.stderr);

    assert!(
        child.status.success(),
        "the refused upload failed: {}\n{stdout}\n{stderr}",
        child.status
    );
    // A filter that matches nothing also exits with 0, and prints no warning.
    assert!(
        stdout.contains("ok. 1 passed;"),
        "the filter did not run exactly this test: {stdout}"
    );

    let warnings: Vec<&str> = stderr
        .lines()
        .filter(|line| line.starts_with("ytsaurus-client: the file cache at"))
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "the fallback is announced once on stderr: {stderr}"
    );
    for named in [CACHE, "Access denied", "Client::with_file_cache"] {
        assert!(warnings[0].contains(named), "{named} is missing: {stderr}");
    }
}

// -------------------------------------------------------------- the stub

/// One request, as the stub got it.
#[derive(Clone, Debug)]
struct Sent {
    /// The last segment of `/api/v4/<command>`.
    command: String,
    /// The `X-YT-Parameters` header, with no change.
    parameters: String,
}

impl Sent {
    /// Returns `true` if the parameters contain `text`. In each use in this
    /// file, `text` is a path: `set` addresses `<path>/@executable`, and
    /// `get_file_from_cache` has a `cache_path` next to its `md5`.
    fn mentions(&self, text: &str) -> bool {
        self.parameters.contains(text)
    }
}

/// The words of the cluster itself for the refusal that this file is about.
const ACCESS_DENIED: &str = "Access denied for user \"tester\": \"write | modify_children\" \
                             permission for node //tmp/yt_wrapper/file_storage/new_cache \
                             is not allowed by any matching ACE";

/// The answer of the stub.
enum Answer {
    /// 200, and this text YSON body.
    Body(String),
    /// Cluster error 901, `Access denied`, in the `X-YT-Error` header.
    Denied,
    /// The same refusal in a category error. A master that puts its answer in a
    /// second error sends the refusal in this form.
    DeniedInside,
    /// A different cluster error.
    Failed(i64, &'static str),
}

impl Answer {
    /// The status line and the body that the stub sends.
    fn parts(&self) -> (&'static str, Option<String>, String) {
        match self {
            Answer::Body(body) => ("200 OK", None, body.clone()),
            Answer::Denied => (
                "403 Forbidden",
                Some(document(901, ACCESS_DENIED)),
                String::new(),
            ),
            Answer::DeniedInside => (
                "403 Forbidden",
                Some(wrapping(
                    1,
                    "Error creating node //tmp/yt_wrapper/file_storage/new_cache",
                    &document(901, ACCESS_DENIED),
                )),
                String::new(),
            ),
            Answer::Failed(code, message) => (
                "400 Bad Request",
                Some(document(*code, message)),
                String::new(),
            ),
        }
    }
}

/// An `X-YT-Error` document. It is JSON, although all the other data is YSON.
fn document(code: i64, message: &str) -> String {
    format!(r#"{{"code":{code},"message":"{}"}}"#, escape(message))
}

/// One error document that contains a second error document, as `inner_errors`
/// does.
fn wrapping(code: i64, message: &str, inner: &str) -> String {
    format!(
        r#"{{"code":{code},"message":"{}","inner_errors":[{inner}]}}"#,
        escape(message)
    )
}

fn escape(message: &str) -> String {
    message.replace('\\', r"\\").replace('"', "\\\"")
}

type Answering = Arc<dyn Fn(&Sent) -> Answer + Send + Sync>;

/// A cluster that answers as the test tells it, and keeps a record of the
/// requests.
struct Cluster {
    proxy: String,
    sent: Arc<Mutex<Vec<Sent>>>,
}

impl Cluster {
    /// A client that points at the cluster, with no retries, which make the
    /// record unclear.
    fn client(&self) -> Client {
        Client::new(&self.proxy).with_retries(RetryPolicy::none())
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().expect("not poisoned").clone()
    }
}

fn commands(sent: &[Sent]) -> Vec<&str> {
    sent.iter().map(|s| s.command.as_str()).collect()
}

fn cluster(answer: impl Fn(&Sent) -> Answer + Send + Sync + 'static) -> Cluster {
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    let proxy = format!("http://{}", listener.local_addr().expect("has an address"));
    let sent = Arc::new(Mutex::new(Vec::new()));

    let answering: Answering = Arc::new(answer);
    let log = Arc::clone(&sent);
    // One thread for each connection. The client does not read the body of an
    // error response. Thus that connection goes out of the pool and the client
    // opens a new connection. If the stub serves connections one after the
    // other, the new connection waits forever.
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let answering = Arc::clone(&answering);
            let log = Arc::clone(&log);
            std::thread::spawn(move || serve(&stream, &answering, &log));
        }
    });

    Cluster { proxy, sent }
}

/// Answers each request on one connection until the client closes it.
fn serve(stream: &TcpStream, answer: &Answering, log: &Mutex<Vec<Sent>>) {
    // A pooled connection that the client does not use again must not hold a
    // thread forever.
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("sets a timeout");
    let mut writer = stream.try_clone().expect("clones");
    let mut reader = BufReader::new(stream.try_clone().expect("clones"));

    while let Some(request) = read_request(&mut reader) {
        log.lock().expect("not poisoned").push(request.clone());

        let (status, error, body) = answer(&request).parts();
        let mut reply = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n", body.len());
        if let Some(error) = error {
            // The client reads this header first, for each status.
            reply.push_str(&format!("X-YT-Error: {error}\r\n"));
        }
        reply.push_str("Content-Type: application/x-yt-yson-text\r\n\r\n");
        reply.push_str(&body);

        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
        writer.flush().ok();
    }
}

/// One request from the wire, or `None` when there are no more requests.
fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Sent> {
    let mut head = String::new();
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return None,
            Ok(_) if line == "\r\n" => break,
            Ok(_) => head.push_str(&line),
        }
    }

    // The stub reads the body before the reply. If not, a client that continues
    // to write the body reports a broken pipe. Each request in this file gives
    // its length.
    if let Some(length) = header(&head, "content-length").and_then(|v| v.parse().ok()) {
        let mut body = vec![0_u8; length];
        reader.read_exact(&mut body).ok()?;
    }

    Some(Sent {
        // "POST /api/v4/create HTTP/1.1"
        command: head
            .lines()
            .next()?
            .split_whitespace()
            .nth(1)?
            .rsplit('/')
            .next()?
            .to_owned(),
        parameters: header(&head, "x-yt-parameters").unwrap_or_default(),
    })
}

/// One header of a request. The comparison of names ignores the case, as in
/// HTTP.
fn header(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find(|line| {
            line.to_lowercase()
                .starts_with(&format!("{}:", name.to_lowercase()))
        })
        .map(|line| line[line.find(':').unwrap_or(0) + 1..].trim().to_owned())
}

/// A "worker binary" on disk, with the name of the test that uses it. Its
/// contents are not important: only `upload_current_exe` does a check for an
/// ELF.
fn worker_file(name: &str) -> std::path::PathBuf {
    let directory = std::env::temp_dir().join(format!("ytsaurus-rs-cache-{}", std::process::id()));
    std::fs::create_dir_all(&directory).expect("creates");
    let path = directory.join(name);
    std::fs::write(&path, format!("not really a worker: {name}")).expect("writes");
    path
}
