//! Smoke-test worker: it shows that the fully static musl build pipeline
//! operates.
//!
//! Build it with the same command as an actual worker:
//!
//! ```sh
//! cargo build -p ytsaurus-job --example hello \
//!     --profile release-worker --target x86_64-unknown-linux-musl
//! file target/x86_64-unknown-linux-musl/release-worker/hello
//! ```

fn main() {
    println!("hello from a statically linked ytsaurus-rs worker");
}
