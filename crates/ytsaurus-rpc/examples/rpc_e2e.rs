//! An end-to-end run against an actual RPC proxy. The example makes a dynamic
//! table and writes to it in a transaction. Then it does a lookup of the
//! rows, selects them, deletes one, and examines each answer.
//!
//! This example is the check that the four layers operate together. All
//! other tests use golden vectors and stubs, and only this example uses an
//! actual proxy. To run the example, start the local cluster script of the
//! repository, which enables an RPC proxy on port 8011. Then run the example:
//!
//! ```sh
//! tests/cluster-e2e/run_local_cluster.sh
//! cargo run -p ytsaurus-rpc --example rpc_e2e
//! ```
//!
//! `YT_RPC_PROXY` overrides the address. `YT_TOKEN` gives a token for a
//! cluster that has authentication on. The example makes the table through
//! HTTP, at `YT_PROXY` (`host:port`, no scheme, `localhost:8000` by default).
//! The work to make and mount tables is Cypress work, which this crate does
//! not wrap by design. The RPC path here is only the subset that the crate
//! implements.

use std::time::Duration;

use ytsaurus_rpc::client::{
    Client, LookupOptions, SelectOptions, StartTransactionOptions, TransactionType,
};
use ytsaurus_rpc::wire::{MaybeRow, Row, UnversionedValue, Value};

const TABLE: &str = "//tmp/ytsaurus_rpc_e2e";
const COLUMNS: &[&str] = &["key", "value"];

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::var("YT_RPC_PROXY").unwrap_or_else(|_| "localhost:8011".to_owned());
    let http = std::env::var("YT_PROXY").unwrap_or_else(|_| "localhost:8000".to_owned());
    let token = std::env::var("YT_TOKEN").ok();

    println!("== preparing {TABLE} over HTTP at {http}");
    prepare_table(&http, token.as_deref())?;

    println!("== connecting to the RPC proxy at {address}");
    let mut builder = Client::builder(&address).timeout(Duration::from_secs(30));
    if let Some(token) = &token {
        builder = builder.token(token.clone());
    }
    let client = builder.connect().await?;
    println!("   handshake done");

    let proxies = client.discover_proxies(None).await?;
    println!("== discover_proxies -> {proxies:?}");
    assert!(!proxies.is_empty(), "the cluster reported no RPC proxies");

    println!("== writing three rows in a tablet transaction");
    let transaction = client
        .start_transaction(TransactionType::Tablet, StartTransactionOptions::default())
        .await?;
    println!(
        "   transaction {} at timestamp {}",
        transaction.id(),
        transaction.start_timestamp()
    );

    let rows: Vec<Row> = (1..=3)
        .map(|key| {
            vec![
                UnversionedValue::new(0, Value::Int64(key)),
                UnversionedValue::new(1, Value::String(format!("value {key}").into())),
            ]
        })
        .collect();
    transaction.insert_rows(TABLE, COLUMNS, &rows).await?;
    transaction.commit().await?;
    println!("   committed");

    println!("== looking up keys 1, 2 and 99");
    let keys: Vec<Row> = [1, 2, 99]
        .iter()
        .map(|key| vec![UnversionedValue::new(0, Value::Int64(*key))])
        .collect();
    let found = client
        .lookup_rows(TABLE, &["key"], &keys, LookupOptions::default())
        .await?;

    for (key, row) in [1, 2, 99].iter().zip(&found) {
        println!("   {key} -> {}", render(row));
    }
    assert_eq!(found.len(), 3, "one answer per key asked for, in order");
    assert!(found[0].is_some(), "key 1 was written and must be found");
    assert!(found[1].is_some(), "key 2 was written and must be found");
    assert!(
        found[2].is_none(),
        "key 99 was never written, so it must come back as a null row"
    );
    assert_eq!(
        value_of(&found[0], 1),
        Some(Value::String("value 1".into())),
        "the row read back must hold what was written"
    );

    println!("== selecting every row");
    let (selected, columns) = client
        .select_rows_with_columns(
            &format!("* from [{TABLE}] order by key limit 10"),
            SelectOptions::default(),
        )
        .await?;
    println!("   columns {columns:?}");
    for row in &selected {
        println!("   {}", render(row));
    }
    assert_eq!(selected.len(), 3, "three rows were written");

    println!("== deleting key 2");
    let transaction = client
        .start_transaction(TransactionType::Tablet, StartTransactionOptions::default())
        .await?;
    transaction
        .delete_rows(
            TABLE,
            &["key"],
            &[vec![UnversionedValue::new(0, Value::Int64(2))]],
        )
        .await?;
    transaction.commit().await?;

    let after = client
        .lookup_rows(
            TABLE,
            &["key"],
            &[vec![UnversionedValue::new(0, Value::Int64(2))]],
            LookupOptions::default(),
        )
        .await?;
    assert!(after[0].is_none(), "key 2 was deleted and must be gone");
    println!("   key 2 is gone");

    println!("== reading inside a transaction");
    let transaction = client
        .start_transaction(TransactionType::Tablet, StartTransactionOptions::default())
        .await?;
    // A read in a tablet transaction uses only the start timestamp of the
    // transaction. LookupRows has no transaction_id field.
    let in_transaction = transaction
        .lookup_rows(
            TABLE,
            &["key"],
            &[vec![UnversionedValue::new(0, Value::Int64(1))]],
            LookupOptions::default(),
        )
        .await?;
    assert!(
        in_transaction[0].is_some(),
        "key 1 is visible in the transaction"
    );
    transaction.ping().await?;
    transaction.abort().await?;
    println!("   read, pinged and aborted");

    println!("\nAll RPC end-to-end checks passed against {address}");
    Ok(())
}

/// Makes and mounts the table through HTTP API v4 with `curl`.
///
/// By design, this function does not use this crate. Cypress and tablet
/// management are not in the scope of the crate. With that work in the
/// crate, it is not clear which work the RPC path did.
fn prepare_table(http: &str, token: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    let schema = r#"[
        {"name":"key","type":"int64","sort_order":"ascending"},
        {"name":"value","type":"string"}
    ]"#;

    command(
        http,
        token,
        "remove",
        &format!(r#"{{"path":"{TABLE}","force":true}}"#),
    )?;
    command(
        http,
        token,
        "create",
        &format!(
            r#"{{"path":"{TABLE}","type":"table","attributes":{{"dynamic":true,"schema":{schema}}}}}"#
        ),
    )?;
    command(
        http,
        token,
        "mount_table",
        &format!(r#"{{"path":"{TABLE}"}}"#),
    )?;

    // The mount is asynchronous. The mount must be complete before a tablet
    // transaction can write to the table.
    for _ in 0..60 {
        let state = command(
            http,
            token,
            "get",
            &format!(r#"{{"path":"{TABLE}/@tablet_state"}}"#),
        )?;
        if state.contains("mounted") {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    Err("the table did not reach the mounted state in 30 seconds".into())
}

fn command(
    http: &str,
    token: Option<&str>,
    name: &str,
    parameters: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut request = std::process::Command::new("curl");
    request
        .arg("-sS")
        .arg("-X")
        .arg("POST")
        .arg(format!("http://{http}/api/v4/{name}"))
        .arg("-H")
        .arg("Content-Type: application/json")
        // When the request is JSON, the proxy also parses the header as JSON.
        // Thus the format must be a JSON string and not the YSON spelling.
        .arg("-H")
        .arg("X-YT-Output-Format: \"json\"")
        .arg("-d")
        .arg(parameters);
    if let Some(token) = token {
        request
            .arg("-H")
            .arg(format!("Authorization: OAuth {token}"));
    }

    let output = request.output()?;
    if !output.status.success() {
        // An error of curl itself (connection refused, incorrect address)
        // must not look like a slow mount. The function returns the error
        // immediately and tells the cause.
        return Err(format!(
            "curl to http://{http}/api/v4/{name} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    let body = String::from_utf8_lossy(&output.stdout).into_owned();
    if body.contains("\"code\"") && body.contains("message") && !body.contains("mounted") {
        // A `remove` of a missing node gives an error, which is expected. The
        // function reports all other errors. Thus a cluster that is not
        // prepared correctly does not look like a protocol defect.
        if name != "remove" {
            return Err(format!("HTTP {name} failed: {body}").into());
        }
    }
    Ok(body)
}

fn render(row: &MaybeRow) -> String {
    match row {
        None => "<missing>".to_owned(),
        Some(values) => {
            let rendered: Vec<String> = values
                .iter()
                .map(|value| format!("{}={:?}", value.id, value.value))
                .collect();
            format!("[{}]", rendered.join(", "))
        }
    }
}

fn value_of(row: &MaybeRow, id: u16) -> Option<Value> {
    row.as_ref()?
        .iter()
        .find(|value| value.id == id)
        .map(|value| value.value.clone())
}
