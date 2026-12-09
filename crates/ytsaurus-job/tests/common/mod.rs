//! Helpers for the tests of the job runtime.
//!
//! This module makes binary YSON by hand and not with the serializer. Thus the
//! tests examine the runtime against the wire format that the YTsaurus
//! documentation gives, and not against our own encoder.

#![allow(dead_code)]

use std::io::{self, Read};

pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

pub fn uvarint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub fn bin_string(s: &[u8], out: &mut Vec<u8>) {
    out.push(0x01);
    uvarint(zigzag(s.len() as i64), out);
    out.extend_from_slice(s);
}

pub fn bin_i64(v: i64, out: &mut Vec<u8>) {
    out.push(0x02);
    uvarint(zigzag(v), out);
}

/// `{key=value}` with a string value.
pub fn bin_row_str(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = vec![b'{'];
    bin_string(key, &mut out);
    out.push(b'=');
    bin_string(value, &mut out);
    out.push(b'}');
    out
}

/// `{key=value}` with an int64 value.
pub fn bin_row_i64(key: &[u8], value: i64) -> Vec<u8> {
    let mut out = vec![b'{'];
    bin_string(key, &mut out);
    out.push(b'=');
    bin_i64(value, &mut out);
    out.push(b'}');
    out
}

/// `<key=value>#` with an int64 attribute: a control record.
pub fn bin_control_i64(key: &[u8], value: i64) -> Vec<u8> {
    let mut out = vec![b'<'];
    bin_string(key, &mut out);
    out.push(b'=');
    bin_i64(value, &mut out);
    out.extend_from_slice(b">#");
    out
}

/// `<key=%true>#`.
pub fn bin_control_bool(key: &[u8], value: bool) -> Vec<u8> {
    let mut out = vec![b'<'];
    bin_string(key, &mut out);
    out.push(b'=');
    out.push(if value { 0x05 } else { 0x04 });
    out.extend_from_slice(b">#");
    out
}

/// Makes a list fragment from records: `a;b;c;`.
pub fn fragment(records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for record in records {
        out.extend_from_slice(record);
        out.push(b';');
    }
    out
}

/// A reader that gives a maximum of `chunk` bytes for each call.
///
/// Actual input comes from a pipe in pieces of different lengths. Thus the
/// runtime must operate with a record that comes in parts, in one read or in
/// many reads. With `chunk` set to 1, each possible division point gets a test.
pub struct ChunkedReader {
    data: Vec<u8>,
    pos: usize,
    chunk: usize,
}

impl ChunkedReader {
    pub fn new(data: Vec<u8>, chunk: usize) -> Self {
        Self {
            data,
            pos: 0,
            chunk: chunk.max(1),
        }
    }
}

impl Read for ChunkedReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self.data.len() - self.pos;
        let n = remaining.min(buf.len()).min(self.chunk);
        buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// A reader that returns `Interrupted` before each read that gives no error.
///
/// `Read::read` can fail with `ErrorKind::Interrupted` when a signal comes.
/// The caller must try again, and must not use it as an error.
pub struct InterruptingReader {
    inner: ChunkedReader,
    interrupt_next: bool,
}

impl InterruptingReader {
    pub fn new(data: Vec<u8>, chunk: usize) -> Self {
        Self {
            inner: ChunkedReader::new(data, chunk),
            interrupt_next: true,
        }
    }
}

impl Read for InterruptingReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.interrupt_next {
            self.interrupt_next = false;
            return Err(io::Error::new(io::ErrorKind::Interrupted, "signal"));
        }
        self.interrupt_next = true;
        self.inner.read(buf)
    }
}

/// A sink that keeps all the bytes that a caller writes to it.
#[derive(Clone, Default)]
pub struct SharedBuffer(pub std::rc::Rc<std::cell::RefCell<Vec<u8>>>);

impl SharedBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn contents(&self) -> Vec<u8> {
        self.0.borrow().clone()
    }
}

impl io::Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A runnable copy of one of the `examples/` workers. This function builds it.
///
/// End-to-end tests run the worker as a cluster does (input rows on fd 0,
/// output tables on fds 1 and 4), because the cluster runs a process. Cargo
/// sets `CARGO_BIN_EXE_<name>` only for `[[bin]]` targets, thus this function
/// calculates the path. The test binary is `<profile>/deps/<name>-<hash>`. The
/// example is `<profile>/examples/<name>`, also with `--release` or `--target`.
///
/// No usual test command reliably builds the runnable example:
/// - `cargo test --all-targets` compiles each example as a libtest harness at
///   `examples/<name>-<hash>`, which answers `running 0 tests` and has no use.
/// - A plain `cargo test` builds runnable examples, but not the four that
///   `Cargo.toml` declares with `test = true` (`counted`, `sessionize`,
///   `shards`, `wordcount`). Those also get the harness. Three of them
///   (`counted`, `sessionize`, `wordcount`) are in the five workers of these
///   tests.
/// - `cargo test --test cat_e2e` builds no examples.
///
/// Thus this function runs `cargo build --example <name>` one time for each
/// name in each test binary. The cargo that started the test holds no lock on
/// the target directory then. The build waits only for a different build.
///
/// # Panics
///
/// If cargo cannot build the example. The message has the output of cargo.
pub fn example(name: &str) -> std::path::PathBuf {
    use std::sync::{Mutex, OnceLock};

    // One build for each name in each process. More than one test in a binary
    // asks for the same worker, and each test runs on its own thread.
    static BUILT: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();

    let mut dir = std::env::current_exe().expect("a test knows its own path");
    dir.pop();
    if dir.ends_with("deps") {
        dir.pop();
    }
    // `<profile>`: `debug` for the `dev` profile, and the name of the profile
    // for all others.
    let profile = dir
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("debug")
        .to_owned();
    dir.push("examples");
    let path = dir.join(name);

    let mut built = BUILT
        .get_or_init(|| Mutex::new(std::collections::HashSet::new()))
        .lock()
        .expect("the build set is only ever locked here");

    // One time for each name in each process, and not only when the binary is
    // missing. An integration test has no dependency on an example target,
    // thus cargo does not build the example again for the test. With a guard
    // on `!path.is_file()`, each run after the first uses the binary that is
    // on the disk. Then the e2e test of an edited worker passes, but its
    // result is for the edit before. Cargo does nothing when nothing changed.
    if built.insert(name.to_owned()) {
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
        let mut command = std::process::Command::new(cargo);
        command.args(["build", "-p", "ytsaurus-job", "--example", name]);
        // The directory of the `dev` profile has the name `debug`, and the
        // command line rejects that name. Thus the one case for which no flag
        // is necessary is also the case that cannot have the flag.
        if profile != "debug" {
            command.args(["--profile", &profile]);
        }

        let out = command
            .output()
            .unwrap_or_else(|e| panic!("could not run cargo to build the `{name}` example: {e}"));
        assert!(
            out.status.success(),
            "building the `{name}` example failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    drop(built);

    assert!(
        path.is_file(),
        "no runnable `{name}` example at {} even after building it",
        path.display()
    );
    path
}
