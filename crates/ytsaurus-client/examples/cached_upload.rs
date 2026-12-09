//! `cached_upload`: one upload of the worker for many launches.
//!
//! The cluster has a file cache with MD5 as the key. `upload_worker_cached`
//! asks the cache first and uploads only on a miss. The example removes the
//! entry of the worker and uploads two times. It makes sure that the second
//! call is a faster cache hit for the same file. Then it runs the cached
//! binary as an identity map.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! scripts/build-worker.sh cat
//! cargo run -p ytsaurus-client --example cached_upload
//! ```
//!
//! The example prints the time of each call. The first call must be a real
//! miss, thus the example uses its own cache, which it can empty:
//! `//tmp/ytsaurus_rs_cached_cache`. On a managed installation, an ordinary
//! user can only read the shared default
//! (`//tmp/yt_wrapper/file_storage/new_cache`, the path of the Python
//! wrapper).
//!
//! `YT_FILE_CACHE` names a different cache. If that cache does not accept
//! the upload, the client gives a warning and uploads out of the cache. If
//! the cache does not let the example remove the entry, the first call is a
//! hit. In the two cases, the example stops and gives the cause.

use std::process::ExitCode;
use std::time::Instant;

use serde::Serialize;
use ytsaurus_client::{CachedFile, Client, ClientError, MapSpec};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_cached";

/// The cache that this example supplies.
///
/// It is adjacent to `BASE`, not in it. `run` removes all of `BASE`. Thus a
/// cache in `BASE` is not there when the step that removes the entry calls
/// `remove`.
const CACHE: &str = "//tmp/ytsaurus_rs_cached_cache";

/// The worker that this example starts, as `scripts/build-worker.sh cat`
/// makes it.
const WORKER: &str = "target/x86_64-unknown-linux-musl/release-worker/cat";

/// Two rows, thus the operation has data to copy.
const SAMPLE: [Row; 2] = [Row { key: "a", count: 1 }, Row { key: "b", count: 2 }];

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ncached_upload failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    // `from_env` applies `YT_FILE_CACHE`. The code also reads the variable
    // here, to print the cache that the numbers came from.
    let cache = std::env::var("YT_FILE_CACHE")
        .map(|named| named.trim().to_owned())
        .ok()
        .filter(|named| !named.is_empty())
        .unwrap_or_else(|| CACHE.to_owned());
    let client = Client::from_env()?.with_file_cache(&cache);

    if !std::path::Path::new(WORKER).exists() {
        eprintln!("worker not found at {WORKER}");
        eprintln!("build it first:  scripts/build-worker.sh cat");
        return Err(ClientError::Config(
            "the worker binary has not been built".to_owned(),
        ));
    }

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    client.create("table", &format!("{BASE}/input"))?;
    client.create("table", &format!("{BASE}/output"))?;
    client.write_table_rows(format!("{BASE}/input"), SAMPLE)?;
    let size = std::fs::metadata(WORKER).map(|m| m.len()).unwrap_or(0);
    done(&format!("{BASE}, worker is {} KiB", size / 1024));
    done(&format!("caching into {cache}"));

    // A cache keeps its entries between runs. When the example removes this
    // entry, the first call is a real upload.
    step("Clearing this binary out of the cache, so the first call is a miss");
    let digest = md5_of(WORKER)?;
    if let Some(cached) = client.file_from_cache(&digest)? {
        // An entry that stays makes the first call a hit, and there is no
        // cold upload to measure.
        if let Err(refused) = client.remove(&cached) {
            return Err(nothing_to_clear(&cache, &cached, &refused));
        }
        done(&format!("removed {cached}"));
    } else {
        done("nothing cached");
    }

    step("First upload");
    let (first, cold) = timed(|| client.upload_worker_cached(WORKER))?;
    describe(&first, cold);
    check("the first call uploaded it", first.uploaded)?;

    // `upload_worker_cached` can return without an error and without the
    // cache, when the cache does not accept the upload. Then there is
    // nothing to show.
    if !first.cached {
        return Err(nothing_to_demonstrate(&first));
    }

    step("Second upload of the same binary");
    let (second, warm) = timed(|| client.upload_worker_cached(WORKER))?;
    describe(&second, warm);

    check("the second call skipped the upload", !second.uploaded)?;
    check("and found it in the cache", second.cached)?;
    check("and found the same file", second.path == first.path)?;
    check(
        &format!(
            "and was quicker: {:.0} ms against {:.0} ms",
            warm.as_secs_f64() * 1000.0,
            cold.as_secs_f64() * 1000.0
        ),
        warm < cold,
    )?;

    step("Running the cached binary");
    // The name of the cached node is the hash. Thus it is necessary to give
    // the sandbox name explicitly. If not, `./cat` finds nothing to run.
    let spec = MapSpec::new(
        "./cat",
        [format!("{BASE}/input")],
        [format!("{BASE}/output")],
    )
    .with_local_file_named(&second.path, &second.name)
    .with_memory_limit(512 * 1024 * 1024);

    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)?;

    let before = client.read_table(format!("{BASE}/input"))?;
    let after = client.read_table(format!("{BASE}/output"))?;
    check(
        "the identity map reproduced its input",
        before == after && !after.is_empty(),
    )?;

    println!("\nOne upload, any number of launches. Tables left at {BASE}, cache at {cache}");
    Ok(())
}

fn timed<T>(
    action: impl FnOnce() -> Result<T, ClientError>,
) -> Result<(T, std::time::Duration), ClientError> {
    let started = Instant::now();
    let value = action()?;
    Ok((value, started.elapsed()))
}

fn describe(file: &CachedFile, took: std::time::Duration) {
    println!(
        "   {} in {:.0} ms -> {}{}",
        if file.uploaded {
            "uploaded"
        } else {
            "cache hit"
        },
        took.as_secs_f64() * 1000.0,
        file.path,
        if file.cached { "" } else { "   (not cached)" }
    );
}

/// Tells why this example stops when the cache does not accept the worker.
///
/// Before this call, the client gave a warning on stderr with the name of the
/// cache and the text of the cluster error. The client then uploaded out of
/// the cache. Thus the second call is also a miss.
fn nothing_to_demonstrate(first: &CachedFile) -> ClientError {
    eprintln!("   FAIL nothing went into the cache, so there is no hit to demonstrate");
    eprintln!("        the worker went to {} instead", first.path);
    eprintln!("        every launch will send the whole binary again until that changes");
    eprintln!("        the warning printed above names the cache that refused it and quotes");
    eprintln!("        the cluster; unset YT_FILE_CACHE to let the example use the one it");
    eprintln!("        brings ({CACHE}), or point it at a path you can write");
    eprintln!("        to, and then the example has something to show");
    ClientError::Config(
        "the file cache would not take the worker, so there is no cache hit to demonstrate"
            .to_owned(),
    )
}

/// Tells why this example stops when the cache has the worker and does not
/// let the example remove it.
///
/// This occurs when `YT_FILE_CACHE` names a cache that a different user
/// owns. The cluster gives an error for `remove`
/// (`Access denied … "remove" permission … is not allowed by any
/// matching ACE`, code 901). Thus the first call is a hit, and the times
/// compare two warm uploads.
fn nothing_to_clear(cache: &str, entry: &str, refused: &ClientError) -> ClientError {
    eprintln!("   FAIL {entry} is in the cache and this installation will not remove it");
    eprintln!("        {refused}");
    eprintln!("        so the first upload would be a hit, and there is no cold call to time");
    eprintln!("        unset YT_FILE_CACHE to use the cache this example brings ({CACHE}),");
    eprintln!("        or point it at one you can write to — {cache} is not that");
    ClientError::Config(format!(
        "the worker is already in {cache} and this caller may not clear it, \
         so there is no cold upload to measure"
    ))
}

/// The same digest that the client calculates, thus the example can remove
/// the entry.
fn md5_of(path: &str) -> Result<String, ClientError> {
    let bytes = std::fs::read(path).map_err(|source| ClientError::io(path, source))?;
    Ok(format!("{:x}", md5::compute(&bytes)))
}

/// A row of the input table. `write_table_rows` serializes the rows, thus the
/// example does not write the bytes of a row.
#[derive(Serialize)]
struct Row {
    key: &'static str,
    count: i64,
}

fn step(what: &str) {
    println!("\n== {what}");
}

fn done(what: &str) {
    println!("   ok {what}");
}

fn check(what: &str, passed: bool) -> Result<(), ClientError> {
    if passed {
        done(what);
        return Ok(());
    }
    eprintln!("   FAIL {what}");
    Err(ClientError::Config(format!("check failed: {what}")))
}
