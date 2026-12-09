//! `schema`: a derived schema, on an actual cluster.
//!
//! The example makes sure that the cluster accepts the schema that
//! `#[derive(TableRow)]` makes, for each column type. It also makes sure that
//! the cluster does not accept a row that does not obey the schema. Then it
//! changes the schema of a table that has rows:
//!
//! - The cluster accepts an optional column.
//! - The cluster does not accept stricter changes.
//! - An empty table accepts the stricter changes.
//!
//! The example also shows the errors that the client gives locally, and tries
//! a descending key column.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example schema
//! ```

use std::process::ExitCode;

use ytsaurus_client::{
    Client, ClientError, Column, ColumnType, SortOrder, TableRow, TableSchema, yson_build,
};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, to_string, to_vec};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_schema";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nschema failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    done(BASE);

    step("Creating a table from the struct its rows have");
    // There is no schema that a person wrote: these are the fields of
    // `Visit`.
    let visits = Visit::table_schema();
    println!("   {}", render(&visits.to_yson()));
    client.create_table(&format!("{BASE}/visits"), &visits)?;

    let stored = client.table_schema(&format!("{BASE}/visits"))?;
    check(
        "the cluster kept the columns as given",
        column_names(&stored) == ["host", "size", "referrer"],
    )?;
    check(
        "and marked the table sorted",
        matches!(
            client.get(&format!("{BASE}/visits/@sorted"))?.node,
            YsonNode::Boolean(true)
        ),
    )?;
    println!("   {}", render(&stored));

    step("Every column type the crate can name");
    let every = TableSchema::new(ALL_TYPES.iter().map(|(name, ty)| {
        let column = Column::new(*name, *ty);
        // `any`, `null` and `void` mean "there can be no value here". The
        // cluster does not accept them as required also.
        if ty.can_be_required() {
            column.required()
        } else {
            column
        }
    }));
    client.create_table(&format!("{BASE}/every_type"), &every)?;
    done(&format!("{} column types accepted", ALL_TYPES.len()));

    step("The schema is a promise the cluster keeps");
    // The cluster must not accept a row that does not have a required column.
    let incomplete = yson_build::map([("host", yson_build::string("example.com"))]);
    let mut rows = to_vec(&incomplete, YsonFormat::Binary)
        .map_err(|e| ClientError::decode("write_table", e.to_string()))?;
    rows.push(b';');

    match client.write_table(format!("{BASE}/visits"), &rows) {
        Ok(()) => {
            eprintln!("   FAIL the cluster accepted a row with no `size`");
            return Err(ClientError::Config(
                "a required column was not enforced".to_owned(),
            ));
        }
        Err(e) => {
            let message = e.to_string();
            check(
                "a row missing a required column is refused",
                message.contains("size") || message.to_lowercase().contains("required"),
            )?;
            println!("   {}", first_line(&message));
        }
    }

    step("Evolving the schema of a table that already has rows");
    // It has its own table. The write that the cluster did not accept left an
    // upload transaction, which holds an exclusive lock on the table above
    // for a short time.
    let visits_path = format!("{BASE}/evolving");
    client.create_table(&visits_path, &Visit::table_schema())?;
    client.write_table(&visits_path, &two_visits()?)?;
    done(&format!("{} rows written", client.row_count(&visits_path)?));

    // The struct has one more field, thus the table gets one more column:
    // these are the fields of `VisitV2`.
    client.alter_table(&visits_path, &VisitV2::table_schema())?;
    check(
        "an optional column can be added to a table with rows in it",
        column_names(&client.table_schema(&visits_path)?) == ["host", "size", "referrer", "note"],
    )?;

    // These changes ask for more than the rows in the table have.
    for (what, schema) in incompatible_changes() {
        match client.alter_table(&visits_path, &schema) {
            Ok(()) => {
                eprintln!("   FAIL {what} was accepted");
                return Err(ClientError::Config(format!("{what} was accepted")));
            }
            Err(e) => println!("   ok {what}: {}", first_line(&e.to_string())),
        }
    }

    // The cluster accepts the same change on an empty table. Thus a trial of
    // a migration on an empty table shows nothing.
    let empty = format!("{BASE}/empty_visits");
    client.create_table(&empty, &Visit::table_schema())?;
    client.alter_table(&empty, &incompatible_changes().swap_remove(0).1)?;
    check(
        "and an empty table accepts what a full one refuses",
        column_names(&client.table_schema(&empty)?) == ["host"],
    )?;

    step("What the client refuses before asking");
    // The same rules, which the client finds locally, with an error that
    // names the column.
    for (what, schema) in local_refusals() {
        match schema.validate() {
            Ok(()) => {
                eprintln!("   FAIL {what} was not caught");
                return Err(ClientError::Config(format!("{what} was not caught")));
            }
            Err(reason) => println!("   ok {what}: {reason}"),
        }
    }

    step("And the one order this cluster will not take");
    // The documentation is on `SortOrder::Descending`. The example reports
    // this and does not assert it, thus it records a cluster that accepts
    // it.
    let descending = TableSchema::new([Column::new("k", ColumnType::Int64)
        .required()
        .sorted(SortOrder::Descending)]);
    match client.create_table(&format!("{BASE}/descending"), &descending) {
        Err(e) => println!("   as documented: {}", first_line(&e.to_string())),
        Ok(()) => println!(
            "   NOTE this cluster accepted a descending key column — \
             the doc on SortOrder::Descending is now out of date"
        ),
    }

    println!("\nA schema the cluster accepts, and enforces. Tables left at {BASE}");
    Ok(())
}

/// The rows that the table holds. The schema comes from this struct and from
/// nothing else.
///
/// The code gives the derive path in full. With the `derive` feature of the
/// client on, `TableRow` is the trait and the macro, and an import of the two
/// is a name clash.
#[derive(ytsaurus_helpers::TableRow)]
#[expect(dead_code)]
struct Visit<'a> {
    /// A key column: it is the sort key of the table.
    #[yt(key)]
    host: &'a str,
    size: i64,
    /// Optional, because the Rust type shows that.
    referrer: Option<&'a str>,
}

/// The same rows, one release after: the struct has one more field.
///
/// The field is optional, because the rows that are in the table do not have
/// it. A table with rows accepts only that type of new column.
#[derive(ytsaurus_helpers::TableRow)]
#[expect(dead_code)]
struct VisitV2<'a> {
    #[yt(key)]
    host: &'a str,
    size: i64,
    referrer: Option<&'a str>,
    note: Option<&'a str>,
}

/// Two rows that agree with the schema, in key sequence because the table is
/// sorted.
fn two_visits() -> Result<Vec<u8>, ClientError> {
    let mut rows = Vec::new();
    for (host, size) in [("a.example", 1_i64), ("b.example", 2)] {
        let row = yson_build::map([
            ("host", yson_build::string(host)),
            ("size", yson_build::int(size)),
        ]);
        rows.extend_from_slice(
            &to_vec(&row, YsonFormat::Binary)
                .map_err(|e| ClientError::decode("write_table", e.to_string()))?,
        );
        rows.push(b';');
    }
    Ok(rows)
}

/// Schema changes that a table with rows does not accept.
///
/// The code uses the first change two times: one time here, and one time on
/// an empty table, where the cluster accepts it.
fn incompatible_changes() -> Vec<(&'static str, TableSchema)> {
    vec![
        (
            "dropping a column",
            TableSchema::new([Column::new("host", ColumnType::Utf8).required().key()]),
        ),
        (
            "adding a required column",
            TableSchema::new([
                Column::new("host", ColumnType::Utf8).required().key(),
                Column::new("size", ColumnType::Int64).required(),
                Column::new("referrer", ColumnType::Utf8),
                Column::new("note", ColumnType::Utf8),
                Column::new("must", ColumnType::Utf8).required(),
            ]),
        ),
        (
            "changing a column's type",
            TableSchema::new([
                Column::new("host", ColumnType::Utf8).required().key(),
                Column::new("size", ColumnType::String).required(),
                Column::new("referrer", ColumnType::Utf8),
                Column::new("note", ColumnType::Utf8),
            ]),
        ),
    ]
}

/// Each type that the crate can name, in one table.
const ALL_TYPES: &[(&str, ColumnType)] = &[
    ("c_int8", ColumnType::Int8),
    ("c_int16", ColumnType::Int16),
    ("c_int32", ColumnType::Int32),
    ("c_int64", ColumnType::Int64),
    ("c_uint8", ColumnType::Uint8),
    ("c_uint16", ColumnType::Uint16),
    ("c_uint32", ColumnType::Uint32),
    ("c_uint64", ColumnType::Uint64),
    ("c_float", ColumnType::Float),
    ("c_double", ColumnType::Double),
    ("c_boolean", ColumnType::Boolean),
    ("c_string", ColumnType::String),
    ("c_utf8", ColumnType::Utf8),
    ("c_any", ColumnType::Any),
    ("c_date", ColumnType::Date),
    ("c_datetime", ColumnType::Datetime),
    ("c_timestamp", ColumnType::Timestamp),
    ("c_interval", ColumnType::Interval),
    ("c_date32", ColumnType::Date32),
    ("c_datetime64", ColumnType::Datetime64),
    ("c_timestamp64", ColumnType::Timestamp64),
    ("c_interval64", ColumnType::Interval64),
    ("c_json", ColumnType::Json),
    ("c_uuid", ColumnType::Uuid),
    ("c_void", ColumnType::Void),
    ("c_null", ColumnType::Null),
];

/// Schemas that the client does not accept, without a request to the
/// cluster.
fn local_refusals() -> Vec<(&'static str, TableSchema)> {
    vec![
        (
            "a key column that is not a prefix",
            TableSchema::new([
                Column::new("value", ColumnType::Int64),
                Column::new("key", ColumnType::Utf8).key(),
            ]),
        ),
        (
            "a duplicate column name",
            TableSchema::new([
                Column::new("k", ColumnType::Int64),
                Column::new("k", ColumnType::Utf8),
            ]),
        ),
        (
            "a required any column",
            TableSchema::new([Column::new("blob", ColumnType::Any).required()]),
        ),
        (
            "unique_keys with no key column",
            TableSchema::new([Column::new("v", ColumnType::Int64)]).with_unique_keys(true),
        ),
        (
            "a column named after an attribute",
            TableSchema::new([Column::new("@id", ColumnType::Int64)]),
        ),
    ]
}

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
    let text = to_string(value, YsonFormat::Text).unwrap_or_default();
    if text.len() > 220 {
        format!("{}…", &text[..220])
    } else {
        text
    }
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
