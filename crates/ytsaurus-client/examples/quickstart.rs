//! `quickstart`: the quick start of the README. It writes a static table and
//! reads it back as Rust values through HTTP, then does one dynamic-table
//! read through `TableClient`.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example quickstart
//! ```
//!
//! This crate has no API to make or mount a dynamic table. Thus the dynamic
//! part reads a table that is there and mounted, with its name in
//! `YT_DYNAMIC_TABLE`. The example does not do this part when the variable is
//! not set or is empty, which is how the client reads an empty variable.
//!
//! `create_client` and `create_rpc_client` send no token: the dynamic part
//! does not use the token that `Client::from_env` found for the static part.
//! For a cluster that must have a token, `create_client_with_token` or
//! `create_rpc_client_with_token` is necessary.
//!
//! The dynamic part also reads `YT_PROXY` itself. It trims the value as
//! `from_env` does, but does not apply `YT_PROXY_SUFFIX`: `Client` has no
//! accessor for the address that `from_env` resolved. To use the two parts,
//! write the address in full.
//!
//! The dynamic part goes through HTTP only. Keep `cfg` out of the quoted
//! block, where it names a feature of the crate of the reader.
//! `both_transports.rs` runs the same calls through the two transports.

// README-START
use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, TableRow};

#[derive(Serialize, Deserialize, Debug, PartialEq, ytsaurus_helpers::TableRow)]
struct Contact {
    name: String,
    age: i64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A static table through HTTP, as Rust values.
    let client = Client::from_env()?;
    let path = "//tmp/ytsaurus_rs_quickstart";
    client.remove_tree(path)?;
    client.create_table(path, &Contact::table_schema())?;
    let rows = vec![Contact {
        name: "Ann".into(),
        age: 31,
    }];
    client.write_table_rows(path, &rows)?;
    assert_eq!(client.read_table_rows::<Contact>(path)?, rows);
    println!("wrote and read back {path}");

    // A dynamic table.
    let table = std::env::var("YT_DYNAMIC_TABLE").unwrap_or_default();
    if !table.trim().is_empty() {
        let tables = ytsaurus_client::create_client(std::env::var("YT_PROXY")?.trim())?;
        // With the `rpc` feature: ytsaurus_client::create_rpc_client(&address)?
        let found = tables.select_rows(
            &format!("* from [{}] limit 10", table.trim()),
            &Default::default(),
        )?;
        println!("{} rows", found.len());
    }
    Ok(())
}
// README-END
