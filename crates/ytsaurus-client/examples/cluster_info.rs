//! `cluster_info`: connects, and asks the cluster for data about itself.
//!
//! This is `yt/go/examples/cypress-example` of the Go SDK: one configuration,
//! one typed read of `//@`, one line that gives the creation time of the
//! cluster. This example also makes sure of these items:
//!
//! - The three attributes of the struct are a projection of the dozens that
//!   the node has.
//! - `get` and `get_as` agree.
//! - The same struct reads `//tmp/@`.
//! - A scalar attribute reads into a `String`.
//! - A type that the answer cannot go into is a `ClientError::Decode`.
//!
//! The example writes nothing.
//!
//! - Transport: the `-use-rpc` flag of Go makes an `ythttp` or `ytrpc` client
//!   from one configuration. This example reads Cypress, which only the HTTP
//!   `Client` does. The RPC proxy client (`create_rpc_client`, the `rpc`
//!   feature) serves dynamic tables through `TableClient`.
//! - TLS: the `-use-tls` flag of Go has no equivalent. The `tls` feature is
//!   on by default, thus a flag is not necessary for an `https://` proxy.
//!   Musl worker builds set it to off, because a C cross-compiler is
//!   necessary for `ring` there.
//! - Token: Go has `ReadTokenFromFile: true`. [`Client::from_env`] tries
//!   `YT_TOKEN`, then the file that `YT_TOKEN_PATH` names, then
//!   `~/.yt/token`, where the `yt` CLI looks.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example cluster_info
//! ```

use std::process::ExitCode;

use ytsaurus_client::{Client, ClientError};
use ytsaurus_yson::YsonNode;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ncluster_info failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    // Go: yt.Config{Proxy: *flagProxy, ReadTokenFromFile: true, UseTLS: *flagUseTLS}.
    let client = Client::from_env()?;

    step("Asking the root node when the cluster was created");
    let root: NodeInfo = client.get_as("//@")?;
    // The one line that the Go program prints.
    println!("   cluster was created at {}", root.creation_time);

    // Go decodes this value into `yson.Time`. Here it stays the ISO 8601
    // instant that the cluster sent, and the code does a check of that shape.
    check(
        "the creation time came back as a timestamp",
        !root.creation_time.is_empty()
            && root.creation_time.contains('T')
            && root.creation_time.ends_with('Z'),
    )?;
    done(&format!("in account {}", root.account));

    step("What the struct did not ask for");
    // The same attributes with no type, only to count them.
    let all = client.get("//@")?;
    let offered = match &all.node {
        YsonNode::Map(attributes) => attributes.len(),
        _ => 0,
    };
    check(
        &format!("the cluster offered {offered} attributes, and the struct named 3"),
        offered > 3,
    )?;

    // `get` returns a document that the caller reads. `get_as` returns the
    // type that the document goes into. The two must agree on one attribute.
    let asked_directly = client.get("//@type")?;
    check(
        &format!("//@ is a {} whichever way it is read", root.node_type),
        asked_directly.as_str() == Some(root.node_type.as_str()),
    )?;

    step("The same struct, a different path");
    // Each Cypress node has a type, a creation time and an account.
    let tmp: NodeInfo = client.get_as("//tmp/@")?;
    check(
        &format!(
            "//tmp is a {} created at {}, in account {}",
            tmp.node_type, tmp.creation_time, tmp.account
        ),
        tmp.node_type == "map_node" && !tmp.account.is_empty(),
    )?;

    step("And one attribute on its own, which is no struct at all");
    // A path that ends in a scalar attribute gives the scalar, which `get_as`
    // reads into a `String`. It is not necessary for a cluster to have a
    // name.
    if client.exists("//sys/@cluster_name")? {
        let name: String = client.get_as("//sys/@cluster_name")?;
        check(
            &format!("this cluster calls itself {name:?}"),
            !name.is_empty(),
        )?;
    } else {
        done("//sys/@cluster_name is not set here, which is allowed");
    }

    step("Asking for a type the answer cannot fit");
    // `creation_time` is a timestamp string and `Impossible` wants a number.
    // Thus the result must be an error that names the path, not a panic and
    // not a zero.
    match client.get_as::<Impossible>("//@") {
        Ok(_) => {
            return Err(ClientError::Config(
                "a timestamp string was accepted as a number, so the decoder is not checking"
                    .to_owned(),
            ));
        }
        Err(e) => {
            check(
                "a type that does not fit is an error, not a panic",
                matches!(e, ClientError::Decode { .. }),
            )?;
            println!("   {e}");
        }
    }

    println!("\nOne connection and one typed read, which is the whole Go example.");
    println!("Nothing was written: the one example that leaves the cluster as it found it.");
    Ok(())
}

/// The three attributes that this program uses, from a node that has dozens.
///
/// Go uses `yson:"…"` tags and a `yt.NodeType`. Here the type is the `String`
/// that the cluster sends, with a different name because `type` is a keyword.
#[derive(serde::Deserialize)]
struct NodeInfo {
    #[serde(rename = "type")]
    node_type: String,
    creation_time: String,
    account: String,
}

/// The same attribute, with a type that it cannot have.
///
/// The function of this struct is to cause an error.
#[derive(serde::Deserialize)]
#[expect(dead_code)]
struct Impossible {
    creation_time: u64,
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
