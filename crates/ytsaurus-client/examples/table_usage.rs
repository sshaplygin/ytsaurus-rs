//! `table_usage`: the table example of the Go SDK, with rows as Rust values.
//!
//! `yt/go/examples/table-usage` does these steps:
//!
//! 1. It infers a schema from a struct.
//! 2. It makes a table with the schema.
//! 3. It writes 100 structs.
//! 4. It reads the row count from the attributes of the table.
//! 5. It scans each row into the struct again.
//!
//! This example does the same, command for command, through
//! `write_table_rows` and `read_table_rows`, thus the rows are not YSON in
//! the code. It makes sure of these items:
//!
//! - The schema derived from `Contact` is the schema that the cluster keeps
//!   and applies.
//! - The rows come back in sequence.
//! - `Name`, a struct that names one of the four columns, reads as a
//!   projection.
//!
//! The tables stay in `//tmp/ytsaurus_rs_table_usage`.
//!
//! The Go example has a branch that does not run, which writes the same rows
//! as Skiff. Skiff table I/O here is `write_table_with_format` with
//! `DataFormat::skiff`, or `write_skiff_table`. It gets an encoded Skiff
//! stream and not typed rows, thus this example uses only YSON.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example table_usage
//! ```

use std::process::ExitCode;

use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, ClientError, TableRow};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, to_string};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_table_usage";

/// The same number of rows that the Go example writes.
const ROWS: usize = 100;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ntable_usage failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;
    let contacts = format!("{BASE}/contacts");

    step("Preparing Cypress");
    // A fixed path, where Go uses a new GUID. The remove makes each run the
    // same.
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    done(BASE);

    step("Creating a table from the struct its rows have");
    // `schema.Infer(Contact{})` in Go, the derive here: the code does not
    // write the column list a second time, thus the list cannot disagree with
    // the rows.
    let schema = Contact::table_schema();
    println!("   {}", render(&schema.to_yson()));
    client.create_table(&contacts, &schema)?;
    check(
        "the cluster stored the struct's four columns",
        column_names(&client.table_schema(&contacts)?) == ["name", "email", "phone", "age"],
    )?;

    step(&format!("Writing {ROWS} rows, as Rust values"));
    // Go puts one struct at a time into a writer. This call gives an
    // iterator, and the client encodes the rows in the request body. Thus all
    // the rows are not in memory at the same time.
    client.write_table_rows(&contacts, (0..ROWS).map(contact))?;
    done(&format!("{ROWS} contacts written"));

    step("Asking the cluster how many rows it has");
    let counted = client.row_count(&contacts)?;
    check(&format!("row_count is {counted}"), counted == ROWS as i64)?;

    // The same attribute, read as Go reads it: `@` is the full attribute map.
    // The code deserializes it into a struct of one field, which drops the
    // other attributes.
    let attrs: Attrs = client.get_as(&format!("{contacts}/@"))?;
    check(
        "and the attribute map agrees, read into a one-field struct",
        attrs.row_count == counted,
    )?;

    step("Reading them back, as Rust values");
    let read = client.read_table_rows::<Contact>(&contacts)?;
    check(
        &format!("{} rows came back", read.len()),
        read.len() == ROWS,
    )?;

    // A static table that is not sorted keeps the sequence of the write. Thus
    // the round trip must be the identity. An error names the first row that
    // is different.
    let written: Vec<Contact> = (0..ROWS).map(contact).collect();
    if let Some(n) = read
        .iter()
        .zip(&written)
        .position(|(got, sent)| got != sent)
    {
        eprintln!(
            "   FAIL row {n} came back as {:?}, not {:?}",
            read[n], written[n]
        );
        return Err(ClientError::Config(
            "the round trip did not return what it was given".to_owned(),
        ));
    }
    check(
        "and every one is the row that went in, in order",
        read == written,
    )?;

    step("A struct naming one column is a projection");
    // The decoder does not use the columns that `Name` does not have. The
    // cluster sends all four: the projection is in the type, not in the
    // request.
    let names = client.read_table_rows::<Name>(&contacts)?;
    let first = names.first().map(|row| row.name.as_str());
    check(
        &format!("{} names came back, the first {first:?}", names.len()),
        names.len() == ROWS && first == Some(written[0].name.as_str()),
    )?;

    step("The same projection, in the other direction");
    // A projection does not write: the three columns that it does not have
    // are required in the schema. It has its own table. A write that the
    // cluster did not accept keeps the lock of an upload transaction for a
    // short time after that.
    let partial = format!("{BASE}/partial");
    client.create_table(&partial, &Contact::table_schema())?;
    match client.write_table_rows(&partial, names.iter().take(1)) {
        Ok(()) => {
            eprintln!("   FAIL a row with three columns missing was accepted");
            return Err(ClientError::Config(
                "the derived schema was not enforced".to_owned(),
            ));
        }
        Err(e) => {
            let message = e.to_string();
            check(
                "a row missing the other three columns is refused",
                message.contains("email") || message.to_lowercase().contains("required"),
            )?;
            println!("   {}", first_line(&message));
        }
    }

    println!("\nA hundred Rust values in, and the same hundred out. Nothing here encodes");
    println!("YSON: the schema came off the struct, and the cluster holds the rows to it.");
    println!("A struct naming fewer columns reads them as a projection, and writes nothing.");
    println!("Tables left at {BASE}");
    Ok(())
}

/// The rows that the table holds: `Contact` of the Go example, field for
/// field.
///
/// The schema comes from this struct. serde serializes rows from it and
/// deserializes rows into it. The field names are the column names, where a
/// `yson:"name"` tag is necessary on each field in Go.
///
/// The code gives the derive path in full. With the `derive` feature of the
/// client on, `TableRow` is the trait and the macro, and an import of the two
/// is a name clash.
#[derive(Serialize, Deserialize, PartialEq, Debug, ytsaurus_helpers::TableRow)]
struct Contact {
    name: String,
    email: String,
    phone: String,
    /// `int64`, because the Rust type is `i64`. Go infers the same from
    /// `int`.
    age: i64,
}

/// A projection: the same table, as one column.
///
/// It has `Deserialize` and `Serialize`: the write below shows the difference
/// between the two directions.
#[derive(Serialize, Deserialize)]
struct Name {
    name: String,
}

/// The value that Go reads with
/// `GetNode(ctx, tablePath.Attrs(), &attrs, nil)`.
#[derive(Deserialize)]
struct Attrs {
    row_count: i64,
}

/// The contact with the number `n`.
///
/// The values change with `n`, which is different from Go. Thus the round
/// trip shows if the sequence stayed the same.
fn contact(n: usize) -> Contact {
    Contact {
        name: format!("Gopher {n}"),
        email: format!("gopher{n}@ytsaurus.tech"),
        phone: format!("+7{n:010}"),
        age: 27 + (n % 40) as i64,
    }
}

/// The column names of a schema as the cluster returns it.
fn column_names(schema: &YsonValue) -> Vec<String> {
    let YsonNode::List(columns) = &schema.node else {
        return Vec::new();
    };
    columns
        .iter()
        .filter_map(|column| match &column.node {
            YsonNode::Map(fields) => fields
                .get(b"name".as_slice())
                .and_then(|v| v.as_str())
                .map(str::to_owned),
            _ => None,
        })
        .collect()
}

fn render(value: &YsonValue) -> String {
    to_string(value, YsonFormat::Text).unwrap_or_default()
}

fn first_line(message: &str) -> &str {
    message.lines().next().unwrap_or(message)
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
